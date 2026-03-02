package indexer

import (
	"fmt"
	"testing"

	c "github.com/couchbase/indexing/secondary/common"
)

// ---------------------------------------------------------------------------
// Tests for extractCellFilterAttrs
// ---------------------------------------------------------------------------

// helper: build a ScanRequest wired for bhive with cell filter config.
func makeBhiveScanRequest(cellFilter string, cellFilterFields, includeFields []string) *ScanRequest {
	return &ScanRequest{
		isBhiveScan: true,
		IndexInst: c.IndexInst{
			Defn: c.IndexDefn{
				Include: includeFields,
				VectorMeta: &c.VectorMetadata{
					IsBhive:          true,
					CellFilter:       cellFilter,
					CellFilterFields: cellFilterFields,
				},
			},
		},
	}
}

// helper: create a pointer to secondaryKey that satisfies the IndexKey interface.
func secKey(b []byte) IndexKey {
	sk := secondaryKey(b)
	return &sk
}

// helper: build a CompositeElementFilter representing an equality predicate.
func eqFilter(value []byte) CompositeElementFilter {
	return CompositeElementFilter{
		Low:       secKey(value),
		High:      secKey(value),
		Inclusion: Both,
	}
}

// helper: build a CompositeElementFilter representing a range predicate.
func rangeFilter(low, high []byte) CompositeElementFilter {
	return CompositeElementFilter{
		Low:       secKey(low),
		High:      secKey(high),
		Inclusion: Both,
	}
}

// ---------- 1. Nil / early-return cases ----------

func TestExtractCellFilterAttrs_NotBhive(t *testing.T) {
	r := &ScanRequest{
		isBhiveScan: false,
		IndexInst: c.IndexInst{
			Defn: c.IndexDefn{
				VectorMeta: &c.VectorMetadata{CellFilter: "bloom"},
			},
		},
	}
	if got := extractCellFilterAttrs(r); got != nil {
		t.Fatalf("expected nil for non-bhive scan, got %v", got)
	}
}

func TestExtractCellFilterAttrs_NilVectorMeta(t *testing.T) {
	r := &ScanRequest{
		isBhiveScan: true,
		IndexInst: c.IndexInst{
			Defn: c.IndexDefn{VectorMeta: nil},
		},
	}
	if got := extractCellFilterAttrs(r); got != nil {
		t.Fatalf("expected nil for nil VectorMeta, got %v", got)
	}
}

func TestExtractCellFilterAttrs_EmptyCellFilter(t *testing.T) {
	r := makeBhiveScanRequest("", nil, []string{"region"})
	r.includeColumnFilters = []Filter{{
		CompositeFilters: []CompositeElementFilter{eqFilter([]byte("east"))},
	}}
	if got := extractCellFilterAttrs(r); got != nil {
		t.Fatalf("expected nil when CellFilter is empty, got %v", got)
	}
}

func TestExtractCellFilterAttrs_NoIncludeColumnFilters(t *testing.T) {
	r := makeBhiveScanRequest("bloom", nil, []string{"region"})
	// includeColumnFilters is nil by default
	if got := extractCellFilterAttrs(r); got != nil {
		t.Fatalf("expected nil when includeColumnFilters is empty, got %v", got)
	}
}

func TestExtractCellFilterAttrs_NoTrackedFields(t *testing.T) {
	r := makeBhiveScanRequest("bloom", nil, nil) // no include, no cellFilterFields
	r.includeColumnFilters = []Filter{{
		CompositeFilters: []CompositeElementFilter{eqFilter([]byte("east"))},
	}}
	if got := extractCellFilterAttrs(r); got != nil {
		t.Fatalf("expected nil when no tracked fields, got %v", got)
	}
}

// ---------- 2. Single equality predicate ----------

func TestExtractCellFilterAttrs_SingleEquality(t *testing.T) {
	r := makeBhiveScanRequest("bloom", nil, []string{"region", "category"})
	r.includeColumnFilters = []Filter{{
		CompositeFilters: []CompositeElementFilter{
			eqFilter([]byte("east")),
		},
	}}

	got := extractCellFilterAttrs(r)
	if got == nil {
		t.Fatal("expected non-nil result")
	}
	if len(got) != 1 {
		t.Fatalf("expected 1 attr set, got %d", len(got))
	}

	expectedKey := "region"
	expectedVal := fmt.Sprintf("%x", []byte("east"))
	if got[0][expectedKey] != expectedVal {
		t.Fatalf("expected %s=%s, got %v", expectedKey, expectedVal, got[0])
	}
}

// ---------- 3. Multiple equalities (AND within one scan) ----------

func TestExtractCellFilterAttrs_MultipleEqualities(t *testing.T) {
	r := makeBhiveScanRequest("bloom", nil, []string{"region", "category"})
	r.includeColumnFilters = []Filter{{
		CompositeFilters: []CompositeElementFilter{
			eqFilter([]byte("east")),
			eqFilter([]byte("electronics")),
		},
	}}

	got := extractCellFilterAttrs(r)
	if got == nil || len(got) != 1 {
		t.Fatalf("expected 1 attr set, got %v", got)
	}
	if len(got[0]) != 2 {
		t.Fatalf("expected 2 attrs in set, got %d: %v", len(got[0]), got[0])
	}

	// Verify both fields are present with hex-encoded values
	regionVal := fmt.Sprintf("%x", []byte("east"))
	catVal := fmt.Sprintf("%x", []byte("electronics"))

	if got[0]["region"] != regionVal {
		t.Fatalf("region: expected %s, got %s", regionVal, got[0]["region"])
	}
	if got[0]["category"] != catVal {
		t.Fatalf("category: expected %s, got %s", catVal, got[0]["category"])
	}
}

// ---------- 4. OR logic (multiple scans) ----------

func TestExtractCellFilterAttrs_ORLogic(t *testing.T) {
	r := makeBhiveScanRequest("bloom", nil, []string{"region"})
	// Two scans => OR: region=east OR region=west
	r.includeColumnFilters = []Filter{
		{CompositeFilters: []CompositeElementFilter{eqFilter([]byte("east"))}},
		{CompositeFilters: []CompositeElementFilter{eqFilter([]byte("west"))}},
	}

	got := extractCellFilterAttrs(r)
	if got == nil || len(got) != 2 {
		t.Fatalf("expected 2 attr sets (OR), got %v", got)
	}

	eastHex := fmt.Sprintf("%x", []byte("east"))
	westHex := fmt.Sprintf("%x", []byte("west"))

	if got[0]["region"] != eastHex {
		t.Fatalf("first set: expected region=%s, got %s", eastHex, got[0]["region"])
	}
	if got[1]["region"] != westHex {
		t.Fatalf("second set: expected region=%s, got %s", westHex, got[1]["region"])
	}
}

// ---------- 5. Range predicate is skipped (not equality) ----------

func TestExtractCellFilterAttrs_RangePredicateSkipped(t *testing.T) {
	r := makeBhiveScanRequest("bloom", nil, []string{"price"})
	// price BETWEEN 10 AND 20 => Low != High, so not equality
	r.includeColumnFilters = []Filter{{
		CompositeFilters: []CompositeElementFilter{
			rangeFilter([]byte{10}, []byte{20}),
		},
	}}

	got := extractCellFilterAttrs(r)
	if got != nil {
		t.Fatalf("expected nil for range predicate, got %v", got)
	}
}

// ---------- 6. CellFilterFields subset ----------

func TestExtractCellFilterAttrs_CellFilterFieldsSubset(t *testing.T) {
	// Include has region, category, price but cellFilterFields only tracks region, category
	r := makeBhiveScanRequest("bloom", []string{"region", "category"}, []string{"region", "category", "price"})
	r.includeColumnFilters = []Filter{{
		CompositeFilters: []CompositeElementFilter{
			eqFilter([]byte("east")),
			eqFilter([]byte("electronics")),
			eqFilter([]byte("100")), // price - but only 2 tracked fields
		},
	}}

	got := extractCellFilterAttrs(r)
	if got == nil || len(got) != 1 {
		t.Fatalf("expected 1 attr set, got %v", got)
	}

	// Only region and category should be in the attrs (not price)
	// because trackedFields = CellFilterFields = ["region", "category"]
	if len(got[0]) != 2 {
		t.Fatalf("expected 2 attrs (region, category), got %d: %v", len(got[0]), got[0])
	}
	if _, ok := got[0]["region"]; !ok {
		t.Fatal("expected region in attrs")
	}
	if _, ok := got[0]["category"]; !ok {
		t.Fatal("expected category in attrs")
	}
}

func TestExtractCellFilterAttrs_CellFilterFieldsReorderedSubset(t *testing.T) {
	// include filters are emitted in INCLUDE order: direction, gender, price
	// but cellFilterFields may be a subset in arbitrary order.
	r := makeBhiveScanRequest("bloom", []string{"gender", "direction"}, []string{"direction", "gender", "price"})
	r.includeColumnFilters = []Filter{{
		CompositeFilters: []CompositeElementFilter{
			eqFilter([]byte("east")),   // direction
			eqFilter([]byte("female")), // gender
			eqFilter([]byte("100")),    // price
		},
	}}

	got := extractCellFilterAttrs(r)
	if got == nil || len(got) != 1 {
		t.Fatalf("expected 1 attr set, got %v", got)
	}
	if len(got[0]) != 2 {
		t.Fatalf("expected 2 attrs (gender, direction), got %d: %v", len(got[0]), got[0])
	}

	expectedGender := fmt.Sprintf("%x", []byte("female"))
	expectedDirection := fmt.Sprintf("%x", []byte("east"))
	if got[0]["gender"] != expectedGender {
		t.Fatalf("expected gender=%s, got %s", expectedGender, got[0]["gender"])
	}
	if got[0]["direction"] != expectedDirection {
		t.Fatalf("expected direction=%s, got %s", expectedDirection, got[0]["direction"])
	}
}

// ---------- 7. Hashmap filter type ----------

func TestExtractCellFilterAttrs_HashmapFilter(t *testing.T) {
	// Should work identically to bloom -- extractCellFilterAttrs doesn't care about filter type
	r := makeBhiveScanRequest("hashmap", nil, []string{"region"})
	r.includeColumnFilters = []Filter{{
		CompositeFilters: []CompositeElementFilter{eqFilter([]byte("east"))},
	}}

	got := extractCellFilterAttrs(r)
	if got == nil || len(got) != 1 {
		t.Fatalf("expected 1 attr set for hashmap, got %v", got)
	}
	expectedVal := fmt.Sprintf("%x", []byte("east"))
	if got[0]["region"] != expectedVal {
		t.Fatalf("expected region=%s, got %s", expectedVal, got[0]["region"])
	}
}

// ---------- 8. Mix of equality and range in same scan ----------

func TestExtractCellFilterAttrs_MixedEqualityAndRange(t *testing.T) {
	r := makeBhiveScanRequest("bloom", nil, []string{"region", "price"})
	r.includeColumnFilters = []Filter{{
		CompositeFilters: []CompositeElementFilter{
			eqFilter([]byte("east")),            // region = "east" -> kept
			rangeFilter([]byte{10}, []byte{20}), // price BETWEEN -> skipped
		},
	}}

	got := extractCellFilterAttrs(r)
	if got == nil || len(got) != 1 {
		t.Fatalf("expected 1 attr set, got %v", got)
	}
	// Only region should be present (price was a range, not equality)
	if len(got[0]) != 1 {
		t.Fatalf("expected 1 attr (region only), got %d: %v", len(got[0]), got[0])
	}
	if _, ok := got[0]["region"]; !ok {
		t.Fatal("expected region in attrs")
	}
}

// ---------- 9. All filters are ranges -> nil ----------

func TestExtractCellFilterAttrs_AllRanges(t *testing.T) {
	r := makeBhiveScanRequest("bloom", nil, []string{"price", "score"})
	r.includeColumnFilters = []Filter{{
		CompositeFilters: []CompositeElementFilter{
			rangeFilter([]byte{10}, []byte{20}),
			rangeFilter([]byte{50}, []byte{90}),
		},
	}}

	got := extractCellFilterAttrs(r)
	if got != nil {
		t.Fatalf("expected nil when all predicates are ranges, got %v", got)
	}
}

// ---------- 10. Complex OR with AND: (region=east AND category=food) OR (region=west) ----------

func TestExtractCellFilterAttrs_ComplexORWithAND(t *testing.T) {
	r := makeBhiveScanRequest("bloom", nil, []string{"region", "category"})
	r.includeColumnFilters = []Filter{
		{
			CompositeFilters: []CompositeElementFilter{
				eqFilter([]byte("east")),
				eqFilter([]byte("food")),
			},
		},
		{
			CompositeFilters: []CompositeElementFilter{
				eqFilter([]byte("west")),
				// no category filter in this scan
			},
		},
	}

	got := extractCellFilterAttrs(r)
	if got == nil || len(got) != 2 {
		t.Fatalf("expected 2 attr sets, got %v", got)
	}

	// First set: region=east AND category=food
	if len(got[0]) != 2 {
		t.Fatalf("first set: expected 2 attrs, got %d", len(got[0]))
	}

	// Second set: region=west only
	if len(got[1]) != 1 {
		t.Fatalf("second set: expected 1 attr, got %d", len(got[1]))
	}
	westHex := fmt.Sprintf("%x", []byte("west"))
	if got[1]["region"] != westHex {
		t.Fatalf("second set: expected region=%s, got %s", westHex, got[1]["region"])
	}
}

// ---------- 11. Hex encoding verification ----------

func TestExtractCellFilterAttrs_HexEncoding(t *testing.T) {
	r := makeBhiveScanRequest("bloom", nil, []string{"region"})
	value := []byte{0xDE, 0xAD, 0xBE, 0xEF}
	r.includeColumnFilters = []Filter{{
		CompositeFilters: []CompositeElementFilter{eqFilter(value)},
	}}

	got := extractCellFilterAttrs(r)
	if got == nil || len(got) != 1 {
		t.Fatalf("expected 1 attr set, got %v", got)
	}

	expected := "deadbeef"
	if got[0]["region"] != expected {
		t.Fatalf("expected hex %s, got %s", expected, got[0]["region"])
	}
}

// ---------- 12. Defaults to Include fields when CellFilterFields is empty ----------

func TestExtractCellFilterAttrs_DefaultsToIncludeFields(t *testing.T) {
	// CellFilterFields is nil -> should use Include fields
	r := makeBhiveScanRequest("bloom", nil, []string{"region", "category"})
	r.includeColumnFilters = []Filter{{
		CompositeFilters: []CompositeElementFilter{
			eqFilter([]byte("east")),
			eqFilter([]byte("food")),
		},
	}}

	got := extractCellFilterAttrs(r)
	if got == nil || len(got) != 1 {
		t.Fatalf("expected 1 attr set, got %v", got)
	}
	if len(got[0]) != 2 {
		t.Fatalf("expected 2 attrs from Include fields, got %d: %v", len(got[0]), got[0])
	}
	if _, ok := got[0]["region"]; !ok {
		t.Fatal("expected region key")
	}
	if _, ok := got[0]["category"]; !ok {
		t.Fatal("expected category key")
	}
}

// ---------- 13. More composite filters than tracked fields -> extra ignored ----------

func TestExtractCellFilterAttrs_ExtraFiltersIgnored(t *testing.T) {
	r := makeBhiveScanRequest("bloom", []string{"region"}, []string{"region", "category", "price"})
	r.includeColumnFilters = []Filter{{
		CompositeFilters: []CompositeElementFilter{
			eqFilter([]byte("east")), // maps to "region" (tracked)
			eqFilter([]byte("food")), // would map to 2nd tracked field but only 1 tracked
			eqFilter([]byte("100")),  // beyond tracked fields
		},
	}}

	got := extractCellFilterAttrs(r)
	if got == nil || len(got) != 1 {
		t.Fatalf("expected 1 attr set, got %v", got)
	}
	// Only 1 tracked field (region), so only 1 attr
	if len(got[0]) != 1 {
		t.Fatalf("expected 1 attr, got %d: %v", len(got[0]), got[0])
	}
}

// ---------- 14. Empty composite filters in a scan -> skipped ----------

func TestExtractCellFilterAttrs_EmptyCompositeFilters(t *testing.T) {
	r := makeBhiveScanRequest("bloom", nil, []string{"region"})
	r.includeColumnFilters = []Filter{
		{CompositeFilters: []CompositeElementFilter{}},                         // empty -> no attrs
		{CompositeFilters: []CompositeElementFilter{eqFilter([]byte("east"))}}, // valid
	}

	got := extractCellFilterAttrs(r)
	if got == nil || len(got) != 1 {
		t.Fatalf("expected 1 attr set (empty scan skipped), got %v", got)
	}
}
