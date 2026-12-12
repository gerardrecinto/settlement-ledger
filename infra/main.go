package main

import (
	"fmt"

	"github.com/pulumi/pulumi-azure-native-sdk/containerservice/v3"
	"github.com/pulumi/pulumi-azure-native-sdk/dbforpostgresql/v3"
	"github.com/pulumi/pulumi-azure-native-sdk/eventhub/v3"
	"github.com/pulumi/pulumi-azure-native-sdk/resources/v3"
	"github.com/pulumi/pulumi/sdk/v3/go/pulumi"
	"github.com/pulumi/pulumi/sdk/v3/go/pulumi/config"
)

// Resources returns the names a deployment creates, so tests can assert on them.
type Resources struct {
	Group    *resources.ResourceGroup
	Postgres *dbforpostgresql.Server
	Cluster  *containerservice.ManagedCluster
	Bus      *eventhub.Namespace
	Charges  *eventhub.EventHub
}

// Build declares a resource group, a private-by-default PostgreSQL flexible server for the
// ledger at production volume, and an AKS cluster that runs the aggregate job.
func Build(ctx *pulumi.Context) (*Resources, error) {
	cfg := config.New(ctx, "")
	location := cfg.Get("location")
	if location == "" {
		location = "westus3"
	}
	adminPassword, err := cfg.TrySecret("pgAdminPassword")
	if err != nil {
		return nil, fmt.Errorf("set it with: pulumi config set --secret pgAdminPassword <value>: %w", err)
	}

	rg, err := resources.NewResourceGroup(ctx, "settlement-rg", &resources.ResourceGroupArgs{
		Location: pulumi.String(location),
		Tags:     pulumi.StringMap{"app": pulumi.String("settlement-ledger")},
	})
	if err != nil {
		return nil, err
	}

	pg, err := dbforpostgresql.NewServer(ctx, "ledger-pg", &dbforpostgresql.ServerArgs{
		ResourceGroupName:          rg.Name,
		Location:                   rg.Location,
		Version:                    pulumi.String("16"),
		AdministratorLogin:         pulumi.String("ledgeradmin"),
		AdministratorLoginPassword: adminPassword,
		Sku: &dbforpostgresql.SkuArgs{
			Name: pulumi.String("Standard_D4ds_v5"),
			Tier: pulumi.String(dbforpostgresql.SkuTierGeneralPurpose),
		},
		Storage: &dbforpostgresql.StorageArgs{StorageSizeGB: pulumi.Int(512)},
		Backup:  &dbforpostgresql.BackupTypeArgs{BackupRetentionDays: pulumi.Int(14)},
	})
	if err != nil {
		return nil, err
	}

	aks, err := containerservice.NewManagedCluster(ctx, "ledger-aks", &containerservice.ManagedClusterArgs{
		ResourceGroupName: rg.Name,
		Location:          rg.Location,
		DnsPrefix:         pulumi.String("settlement"),
		Identity: &containerservice.ManagedClusterIdentityArgs{
			Type: containerservice.ResourceIdentityTypeSystemAssigned,
		},
		AgentPoolProfiles: containerservice.ManagedClusterAgentPoolProfileArray{
			&containerservice.ManagedClusterAgentPoolProfileArgs{
				Name:   pulumi.String("system"),
				Count:  pulumi.Int(2),
				VmSize: pulumi.String("Standard_D2ds_v5"),
				Mode:   pulumi.String(containerservice.AgentPoolModeSystem),
			},
		},
		OidcIssuerProfile: &containerservice.ManagedClusterOIDCIssuerProfileArgs{Enabled: pulumi.Bool(true)},
	})
	if err != nil {
		return nil, err
	}

	// Event Hubs speaks the Kafka protocol, so producers and consumers use ordinary Kafka clients.
	// 32 partitions matches the ingest workers: one owner per partition keeps its sequence tracker local.
	bus, err := eventhub.NewNamespace(ctx, "ledger-bus", &eventhub.NamespaceArgs{
		ResourceGroupName: rg.Name,
		Location:          rg.Location,
		Sku: &eventhub.SkuArgs{
			Name:     pulumi.String(eventhub.SkuNameStandard),
			Tier:     pulumi.String(eventhub.SkuTierStandard),
			Capacity: pulumi.Int(2),
		},
		KafkaEnabled: pulumi.Bool(true),
	})
	if err != nil {
		return nil, err
	}
	hub, err := eventhub.NewEventHub(ctx, "charges", &eventhub.EventHubArgs{
		ResourceGroupName:      rg.Name,
		NamespaceName:          bus.Name,
		PartitionCount:         pulumi.Float64(32),
		MessageRetentionInDays: pulumi.Float64(7), // long enough to replay a missing range after an outage
	})
	if err != nil {
		return nil, err
	}
	if _, err := eventhub.NewConsumerGroup(ctx, "ledger-ingest", &eventhub.ConsumerGroupArgs{
		ResourceGroupName: rg.Name,
		NamespaceName:     bus.Name,
		EventHubName:      hub.Name,
	}); err != nil {
		return nil, err
	}

	ctx.Export("resourceGroup", rg.Name)
	ctx.Export("kafkaBootstrap", pulumi.Sprintf("%s.servicebus.windows.net:9093", bus.Name))
	ctx.Export("postgresHost", pg.FullyQualifiedDomainName)
	ctx.Export("aksName", aks.Name)
	return &Resources{Group: rg, Postgres: pg, Cluster: aks, Bus: bus, Charges: hub}, nil
}

func main() {
	pulumi.Run(func(ctx *pulumi.Context) error {
		_, err := Build(ctx)
		return err
	})
}
