package attach

import (
	"strings"
	"testing"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

func TestM7_2_I12_BuildCleanViewDDL_AllSevenPKTypesAndNamedSchema(t *testing.T) {
	tables := map[string]ViewTable{
		"TypedItems": {
			Name:         "TypedItems",
			RawName:      "TypedItems",
			Columns:      []string{"KeyUuid", "KeyTs", "KeyDate", "KeyBytes", "KeyBool", "KeyInt", "KeyStr", "Payload"},
			TrackingMode: store.TrackingModeInline,
			PrimaryKeys: []PKColumnInfo{
				{Name: "KeyUuid", BaseType: "UUID", Supported: true},
				{Name: "KeyTs", BaseType: "TIMESTAMP", Supported: true},
				{Name: "KeyDate", BaseType: "DATE", Supported: true},
				{Name: "KeyBytes", BaseType: "BYTES", Supported: true},
				{Name: "KeyBool", BaseType: "BOOL", Supported: true},
				{Name: "KeyInt", BaseType: "INT64", Supported: true},
				{Name: "KeyStr", BaseType: "STRING", Supported: true},
			},
		},
		"app.Assets": {
			Name:         "app.Assets",
			Schema:       "app",
			RawName:      "Assets",
			Columns:      []string{"AssetId", "Status"},
			TrackingMode: store.TrackingModeSidecar,
			PrimaryKeys: []PKColumnInfo{
				{Name: "AssetId", BaseType: "STRING", Supported: true},
			},
		},
		"Untracked": {
			Name:         "Untracked",
			RawName:      "Untracked",
			Columns:      []string{"Id"},
			TrackingMode: TrackingModeNone,
			PrimaryKeys:  []PKColumnInfo{{Name: "Id", BaseType: "STRING", Supported: true}},
		},
	}

	plan, err := BuildCleanViewsPlan(tables, ViewsOptions{AllTracked: true})
	if err != nil {
		t.Fatalf("BuildCleanViewsPlan(AllTracked): %v", err)
	}
	if len(plan.Views) != 2 || plan.Views[0] != "TypedItems_Clean" || plan.Views[1] != "app.Assets_Clean" {
		t.Fatalf("unexpected views: %+v", plan.Views)
	}

	typedDDL := plan.DDL[0]
	for _, want := range []string{
		"CREATE OR REPLACE VIEW `TypedItems_Clean` SQL SECURITY INVOKER AS",
		"SELECT t.`KeyUuid`, t.`KeyTs`, t.`KeyDate`, t.`KeyBytes`, t.`KeyBool`, t.`KeyInt`, t.`KeyStr`, t.`Payload`",
		"FROM `TypedItems` AS t",
		"FROM retcon.QuarantinedRows AS q",
		"WHERE q.TableName = 'TypedItems'",
		"AND q.RestoredTs IS NULL",
		"LOWER(CAST(t.`KeyUuid` AS STRING)) = JSON_VALUE(PARSE_JSON(q.RowKey), '$[0]')",
		"FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E*SZ', t.`KeyTs`, 'UTC') = JSON_VALUE(PARSE_JSON(q.RowKey), '$[1]')",
		"CAST(t.`KeyDate` AS STRING) = JSON_VALUE(PARSE_JSON(q.RowKey), '$[2]')",
		"TO_BASE64(t.`KeyBytes`) = JSON_VALUE(PARSE_JSON(q.RowKey), '$[3]')",
		"CASE WHEN t.`KeyBool` THEN 'true' ELSE 'false' END = JSON_VALUE(PARSE_JSON(q.RowKey), '$[4]')",
		"CAST(t.`KeyInt` AS STRING) = JSON_VALUE(PARSE_JSON(q.RowKey), '$[5]')",
		"t.`KeyStr` = JSON_VALUE(PARSE_JSON(q.RowKey), '$[6]')",
	} {
		if !strings.Contains(typedDDL, want) {
			t.Fatalf("TypedItems_Clean DDL missing %q:\n%s", want, typedDDL)
		}
	}
	if strings.Contains(typedDDL, "t.*") {
		t.Fatalf("DDL must not use disallowed t.*:\n%s", typedDDL)
	}

	assetDDL := plan.DDL[1]
	if !strings.Contains(assetDDL, "CREATE OR REPLACE VIEW `app`.`Assets_Clean` SQL SECURITY INVOKER AS") {
		t.Fatalf("unexpected named-schema view DDL:\n%s", assetDDL)
	}
	if !strings.Contains(assetDDL, "WHERE q.TableName = 'app.Assets'") {
		t.Fatalf("named-schema view missing canonical TableName predicate:\n%s", assetDDL)
	}

	formatted := FormatViewsPlan(plan)
	if !strings.HasSuffix(formatted, ";\n") {
		t.Fatalf("FormatViewsPlan should terminate statements with semicolon:\n%s", formatted)
	}

	// Error cases
	if _, err := BuildCleanViewsPlan(tables, ViewsOptions{}); err == nil {
		t.Fatal("expected error when neither Tables nor AllTracked is set")
	}
	if _, err := BuildCleanViewsPlan(tables, ViewsOptions{Tables: []string{"Missing"}}); err == nil {
		t.Fatal("expected error for unknown table")
	}
	if _, _, err := BuildCleanViewDDL(ViewTable{Name: "retcon.AgentSteps"}); err == nil {
		t.Fatal("expected error for internal retcon.* table")
	}
}
