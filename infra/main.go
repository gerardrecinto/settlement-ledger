package main

import (
	"fmt"

	"github.com/pulumi/pulumi-azure-native-sdk/containerservice/v3"
	"github.com/pulumi/pulumi-azure-native-sdk/dbforpostgresql/v3"
	"github.com/pulumi/pulumi-azure-native-sdk/resources/v3"
	"github.com/pulumi/pulumi/sdk/v3/go/pulumi"
	"github.com/pulumi/pulumi/sdk/v3/go/pulumi/config"
)

// Resources returns the names a deployment creates, so tests can assert on them.
type Resources struct {
	Group    *resources.ResourceGroup
	Postgres *dbforpostgresql.Server
	Cluster  *containerservice.ManagedCluster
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

	ctx.Export("resourceGroup", rg.Name)
	ctx.Export("postgresHost", pg.FullyQualifiedDomainName)
	ctx.Export("aksName", aks.Name)
	return &Resources{Group: rg, Postgres: pg, Cluster: aks}, nil
}

func main() {
	pulumi.Run(func(ctx *pulumi.Context) error {
		_, err := Build(ctx)
		return err
	})
}
