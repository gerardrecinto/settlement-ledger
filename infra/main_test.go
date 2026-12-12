package main

import (
	"sync"
	"testing"

	"github.com/pulumi/pulumi/sdk/v3/go/common/resource"
	"github.com/pulumi/pulumi/sdk/v3/go/common/tokens"
	"github.com/pulumi/pulumi/sdk/v3/go/pulumi"
)

type mocks struct {
	mu    sync.Mutex
	types []string
}

func (m *mocks) NewResource(a pulumi.MockResourceArgs) (string, resource.PropertyMap, error) {
	m.mu.Lock()
	m.types = append(m.types, a.TypeToken)
	m.mu.Unlock()
	out := a.Inputs.Copy()
	out["fullyQualifiedDomainName"] = resource.NewStringProperty("ledger-pg.postgres.database.azure.com")
	return a.Name + "_id", out, nil
}

func (m *mocks) Call(pulumi.MockCallArgs) (resource.PropertyMap, error) {
	return resource.PropertyMap{}, nil
}

func TestBuildDeclaresGroupDatabaseClusterAndBus(t *testing.T) {
	m := &mocks{}
	err := pulumi.RunErr(func(ctx *pulumi.Context) error {
		_, err := Build(ctx)
		return err
	}, pulumi.WithMocks("settlement-ledger-infra", "test", m), func(info *pulumi.RunInfo) {
		info.Config = map[string]string{"settlement-ledger-infra:pgAdminPassword": "x"}
		info.Project = "settlement-ledger-infra"
		info.Stack = "test"
	})
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{
		"azure-native:resources:ResourceGroup":         false,
		"azure-native:dbforpostgresql:Server":          false,
		"azure-native:containerservice:ManagedCluster": false,
		"azure-native:eventhub:Namespace":              false,
		"azure-native:eventhub:EventHub":               false,
		"azure-native:eventhub:ConsumerGroup":          false,
	}
	for _, ty := range m.types {
		if _, ok := want[ty]; ok {
			want[ty] = true
		}
	}
	for ty, ok := range want {
		if !ok {
			t.Errorf("%s was not declared; got %v", ty, m.types)
		}
	}
	_ = tokens.Type("")
}

func TestBuildNeedsAdminPassword(t *testing.T) {
	err := pulumi.RunErr(func(ctx *pulumi.Context) error {
		_, err := Build(ctx)
		return err
	}, pulumi.WithMocks("settlement-ledger-infra", "test", &mocks{}))
	if err == nil {
		t.Fatal("expected an error when pgAdminPassword is missing")
	}
}
