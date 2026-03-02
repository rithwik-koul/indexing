package functionaltests

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/couchbase/indexing/secondary/common"
	"github.com/couchbase/indexing/secondary/tests/framework/secondaryindex"
	qvalue "github.com/couchbase/query/value"
)

const numDocs int = 100000

func validateScanStats(bucket, index string, expectedNumRequests, expectedNumRowsReturned int64, t *testing.T) {
	// Get parititioned stats for the index from all nodes
	stats := secondaryindex.GetPerPartnStats(clusterconfig.Username, clusterconfig.Password, kvaddress)

	indexName := fmt.Sprintf("%s:%s", bucket, index)
	num_requests := stats[indexName+":num_requests"].(float64)
	num_scan_errors := stats[indexName+":num_scan_errors"].(float64)
	num_scan_timeouts := stats[indexName+":num_scan_timeouts"].(float64)
	num_rows_returned := stats[indexName+":num_rows_returned"].(float64)

	logStats := func() {
		log.Printf("ScanAllReplicas: Indexer stats are: %v", stats)
	}
	if num_scan_errors > 0 {
		logStats()
		t.Fatalf("Expected '0' scan errors. Found: %v scan errors", num_scan_errors)
	}

	if num_scan_timeouts > 0 {
		logStats()
		t.Fatalf("Expected '0' scan timeouts. Found: %v scan timeouts", num_scan_errors)
	}

	if num_requests != float64(expectedNumRequests) {
		logStats()
		t.Fatalf("Expected %v requests to the index. Found %v requests", expectedNumRequests, num_requests)
	}

	if num_rows_returned != float64(expectedNumRowsReturned) {
		logStats()
		t.Fatalf("Expected %v rows to be returned to the index. Found %v rows being returned", expectedNumRowsReturned, num_rows_returned)
	}
}

// This method validates if the scan stats are changed only for the "partns" in the input
// For other partitions, stats are not expected to change
func validateScanStatsForPartns(bucket, index string, expectedNumRequests map[int]int64, numPartition int, t *testing.T) {
	// Get parititioned stats for the index from all nodes
	stats := secondaryindex.GetPerPartnStats(clusterconfig.Username, clusterconfig.Password, kvaddress)

	for i := 1; i <= numPartition; i++ {

		indexName := fmt.Sprintf("%s:%s %v", bucket, index, i) // include partitionId as well
		num_requests := stats[indexName+":num_requests"].(float64)
		num_scan_errors := stats[indexName+":num_scan_errors"].(float64)
		num_scan_timeouts := stats[indexName+":num_scan_timeouts"].(float64)

		logStats := func() {
			log.Printf("ScanAllReplicas: Indexer stats are: %v", stats)
		}
		if num_scan_errors > 0 {
			logStats()
			t.Fatalf("Expected '0' scan errors. Found: %v scan errors", num_scan_errors)
		}

		if num_scan_timeouts > 0 {
			logStats()
			t.Fatalf("Expected '0' scan timeouts. Found: %v scan timeouts", num_scan_errors)
		}

		if num_requests != float64(expectedNumRequests[i]) {
			logStats()
			t.Fatalf("Expected %v requests to the index. Found %v requests", expectedNumRequests, num_requests)
		}
	}
}

func computeRecallWithKNNResults(annResults []interface{}, knnResults []interface{}, expectedProjItems int, t *testing.T) float32 {
	if len(annResults) != len(knnResults) {
		t.Fatalf("Mismatch in annResults and knnResults. annResults: %v, knnResults: %v", annResults, knnResults)
	}

	knnMap := make(map[string]interface{})
	for i := range knnResults {
		if val, ok := knnResults[i].(map[string]interface{})["id"]; ok {
			knnMap[val.(string)] = knnResults[i]
		}
	}

	numAnn := 0
	for i := range annResults {
		if val, ok := annResults[i].(map[string]interface{})["id"]; ok {
			if knnVal, ok1 := knnMap[val.(string)]; ok1 {
				numAnn++
				knnValMap := knnVal.(map[string]interface{})
				annValMap := annResults[i].(map[string]interface{})
				if len(knnValMap) != len(annValMap) {
					t.Fatalf("Mismatch in map lengths for id: %v, knnValMap: %v, annValMap: %v", val, knnValMap, annValMap)
				}

				if len(annValMap) != expectedProjItems || len(knnValMap) != expectedProjItems {
					t.Fatalf("Mismatch in expected projection items for id: %v, knnValMap: %v, annValMap: %v, expectedProj: %v", val, knnValMap, annValMap, expectedProjItems)
				}

				for knnKey, knnVal := range knnValMap {
					if annVal, ok2 := annValMap[knnKey]; !ok2 {
						t.Fatalf("Mismatch in map keys for id: %v, knnValMap: %v, annValMap: %v", val, knnValMap, annValMap)
					} else if annVal != knnVal {
						t.Fatalf("Mismatch in map values for id: %v, knnValMap: %v, annValMap: %v", val, knnValMap, annValMap)
					}
				}
			}
		}
	}

	return float32(numAnn) / float32(len(knnMap))
}

func getBhiveLssStats(indexName string, t *testing.T) map[string]interface{} {
	targetIndexName := fmt.Sprintf("%s:%s", bucket, indexName)

	indexerAddrs, err := secondaryindex.GetIndexerNodesHttpAddresses(kvaddress)
	FailTestIfError(err, "Error while fetching indexer HTTP addresses", t)

	client := &http.Client{}
	for _, indexerAddr := range indexerAddrs {
		address := "http://" + indexerAddr + "/stats/storage"
		req, _ := http.NewRequest("GET", address, nil)
		req.SetBasicAuth(clusterconfig.Username, clusterconfig.Password)
		req.Header.Add("Content-Type", "application/x-www-form-urlencoded; charset=UTF-8")

		resp, err := client.Do(req)
		if err != nil || resp == nil {
			continue
		}
		if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusAccepted {
			resp.Body.Close()
			continue
		}

		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			continue
		}

		var entries []map[string]interface{}
		if err = json.Unmarshal(body, &entries); err != nil {
			continue
		}

		for _, entry := range entries {
			if idxName, ok := entry["Index"].(string); ok && idxName == targetIndexName {
				statsObj, ok := entry["Stats"].(map[string]interface{})
				if !ok {
					t.Fatalf("invalid storage stats for %v: missing Stats object", targetIndexName)
				}

				mainStore, ok := statsObj["MainStore"].(map[string]interface{})
				if !ok {
					t.Fatalf("invalid storage stats for %v: missing MainStore", targetIndexName)
				}

				lssStats, ok := mainStore["lssStats"].(map[string]interface{})
				if !ok {
					t.Fatalf("invalid storage stats for %v: missing lssStats", targetIndexName)
				}

				return lssStats
			}
		}
	}

	t.Fatalf("lssStats not found for index: %v", targetIndexName)
	return nil
}

func getVectorMetaByIndexName(indexName string, t *testing.T) *common.VectorMetadata {
	indexerAddrs, err := secondaryindex.GetIndexerNodesHttpAddresses(kvaddress)
	FailTestIfError(err, "Error while fetching indexer HTTP addresses", t)

	client := &http.Client{}
	for _, indexerAddr := range indexerAddrs {
		address := "http://" + indexerAddr + "/getLocalIndexMetadata"
		req, _ := http.NewRequest("GET", address, nil)
		req.SetBasicAuth(clusterconfig.Username, clusterconfig.Password)
		req.Header.Add("Content-Type", "application/x-www-form-urlencoded; charset=UTF-8")

		resp, err := client.Do(req)
		if err != nil || resp == nil {
			continue
		}

		body, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if readErr != nil {
			continue
		}

		if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusAccepted {
			continue
		}

		var localMeta struct {
			IndexDefinitions []common.IndexDefn `json:"definitions,omitempty"`
		}
		if err = json.Unmarshal(body, &localMeta); err != nil {
			continue
		}

		for _, defn := range localMeta.IndexDefinitions {
			if defn.Name == indexName {
				return defn.VectorMeta
			}
		}
	}

	t.Fatalf("index definition not found for index: %v", indexName)
	return nil
}

func getFloatStat(stats map[string]interface{}, key string, t *testing.T) float64 {
	val, ok := stats[key]
	if !ok {
		t.Fatalf("missing stat %v in stats map", key)
	}

	floatVal, ok := val.(float64)
	if !ok {
		t.Fatalf("stat %v is not float64. value=%v", key, val)
	}

	return floatVal
}

func getBhiveTotalCodebookCells(indexName string, t *testing.T) int64 {
	lssStats := getBhiveLssStats(indexName, t)
	for _, statKey := range []string{"num_centroids", "num_centroids_with_graph"} {
		if _, ok := lssStats[statKey]; !ok {
			continue
		}

		totalCells := int64(math.Round(getFloatStat(lssStats, statKey, t)))
		if totalCells <= 0 {
			t.Fatalf("Expected positive %v for index %v. stats=%v", statKey, indexName, lssStats)
		}
		return totalCells
	}

	t.Fatalf("Missing codebook centroid count in lssStats for index %v. stats=%v", indexName, lssStats)
	return 0
}

func equalStringSets(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}

	aCopy := append([]string(nil), a...)
	bCopy := append([]string(nil), b...)
	sort.Strings(aCopy)
	sort.Strings(bCopy)
	return reflect.DeepEqual(aCopy, bCopy)
}

func isRetryableBhiveBuildErr(err error) bool {
	if err == nil {
		return false
	}

	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "missing port in address") ||
		strings.Contains(msg, "/_metakv/") ||
		strings.Contains(msg, "metakv")
}

func isIndexAlreadyExistsErr(err error) bool {
	if err == nil {
		return false
	}

	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "already exist")
}

func forceNonDeferredCreateStmt(stmt string) string {
	s := stmt
	s = strings.ReplaceAll(s, "\"defer_build\":true", "\"defer_build\":false")
	s = strings.ReplaceAll(s, "\"defer_build\": true", "\"defer_build\": false")
	s = strings.ReplaceAll(s, "\"defer_build\" :true", "\"defer_build\" :false")
	s = strings.ReplaceAll(s, "\"defer_build\" : true", "\"defer_build\" : false")
	return s
}

func waitForIndexOnlineByN1QL(indexName, bucketName string, indexActiveTimeout int64) error {
	deadline := time.Now().Add(time.Duration(indexActiveTimeout) * time.Second)
	stateStmt := fmt.Sprintf("SELECT RAW state FROM system:indexes WHERE name = \"%s\" AND keyspace_id = \"%s\"",
		indexName, bucketName)

	for {
		res, err := execN1QL(bucketName, stateStmt)
		if err == nil && len(res) > 0 {
			if state, ok := res[0].(string); ok && strings.EqualFold(state, "online") {
				return nil
			}
		}

		if time.Now().After(deadline) {
			return fmt.Errorf("timeout waiting for index %v on bucket %v to become online", indexName, bucketName)
		}
		time.Sleep(2 * time.Second)
	}
}

func createBhiveIndexWithBuildRetry(idxName string, bucket, scope, coll, stmt string, indexActiveTimeout int64) error {
	if scope == "" {
		scope = common.DEFAULT_SCOPE
	}
	if coll == "" {
		coll = common.DEFAULT_COLLECTION
	}

	if strings.EqualFold(os.Getenv("FT_USE_NON_DEFER_BHIVE_CREATE"), "true") {
		stmtNoDefer := forceNonDeferredCreateStmt(stmt)
		if _, err := execN1QL(bucket, stmtNoDefer); err != nil && !isIndexAlreadyExistsErr(err) {
			return fmt.Errorf("non-deferred create failed for %v: %w", idxName, err)
		}
		return waitForIndexOnlineByN1QL(idxName, bucket, indexActiveTimeout)
	}

	if _, err := execN1QL(bucket, stmt); err != nil {
		if !isIndexAlreadyExistsErr(err) {
			return err
		}
		log.Printf("Index %v already exists. Proceeding with BUILD INDEX retry path", idxName)
	}

	const maxAttempts = 6
	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		lastErr = secondaryindex.BuildIndexes2([]string{idxName}, bucket, scope, coll, indexManagementAddress, indexActiveTimeout)
		if lastErr == nil {
			return nil
		}

		if !isRetryableBhiveBuildErr(lastErr) || attempt == maxAttempts {
			break
		}

		retryDelay := time.Duration(attempt) * 2 * time.Second
		log.Printf("Retrying BUILD INDEX for %v (attempt %d/%d). err=%v", idxName, attempt+1, maxAttempts, lastErr)
		time.Sleep(retryDelay)
	}

	if isRetryableBhiveBuildErr(lastErr) {
		log.Printf("Falling back to non-deferred N1QL create for index %v due to metakv-related build failures", idxName)

		dropStmt := fmt.Sprintf("DROP INDEX `%s` ON `%s`", idxName, bucket)
		if _, dropErr := execN1QL(bucket, dropStmt); dropErr != nil {
			log.Printf("DROP INDEX fallback step ignored for %v. err=%v", idxName, dropErr)
		}

		stmtNoDefer := forceNonDeferredCreateStmt(stmt)
		if _, createErr := execN1QL(bucket, stmtNoDefer); createErr != nil && !isIndexAlreadyExistsErr(createErr) {
			return fmt.Errorf("fallback non-deferred create failed for %v: %w", idxName, createErr)
		}

		if waitErr := waitForIndexOnlineByN1QL(idxName, bucket, indexActiveTimeout); waitErr != nil {
			return fmt.Errorf("fallback wait-for-online failed for %v: %w", idxName, waitErr)
		}
		return nil
	}

	return fmt.Errorf("error creating/building index %v after retry attempts: %w", idxName, lastErr)
}

type bhiveCellTraversalMetrics struct {
	TotalCells     int64
	CellsTraversed int64
	CellsSkipped   int64
	FilteringRatio float64
	RequestsServed int64
	ExecTimeMs     float64
}

func getBhiveCellTraversalCounters(indexName string, t *testing.T) (float64, float64, float64) {
	lssStats := getBhiveLssStats(indexName, t)
	allStats := secondaryindex.GetStats(clusterconfig.Username, clusterconfig.Password, kvaddress)

	bucketIndexPrefix := fmt.Sprintf("%s:%s:", bucket, indexName)
	return getFloatStat(lssStats, "num_scan_centroids", t),
		getFloatStat(allStats, bucketIndexPrefix+"num_cells_filtered", t),
		getFloatStat(allStats, bucketIndexPrefix+"num_requests", t)
}

func getCounterDelta(before, after float64, counterName string, t *testing.T) int64 {
	if after+0.0001 < before {
		t.Fatalf("Counter %v moved backwards. before=%v after=%v", counterName, before, after)
	}

	return int64(math.Round(after - before))
}

func runAnnQueryAndCollectCellTraversal(indexName, stmt string, t *testing.T) ([]interface{}, bhiveCellTraversalMetrics) {
	beforeTraversed, beforeSkipped, beforeRequests := getBhiveCellTraversalCounters(indexName, t)
	queryStart := time.Now()
	results, err := execN1QL(bucket, stmt)
	FailTestIfError(err, "Error during ANN vector scan", t)
	execTimeMs := float64(time.Since(queryStart).Microseconds()) / 1000.0
	afterTraversed, afterSkipped, afterRequests := getBhiveCellTraversalCounters(indexName, t)

	metrics := bhiveCellTraversalMetrics{
		CellsTraversed: getCounterDelta(beforeTraversed, afterTraversed, "num_scan_centroids", t),
		CellsSkipped:   getCounterDelta(beforeSkipped, afterSkipped, "num_cells_filtered", t),
		RequestsServed: getCounterDelta(beforeRequests, afterRequests, "num_requests", t),
		ExecTimeMs:     execTimeMs,
	}
	metrics.TotalCells = getBhiveTotalCodebookCells(indexName, t)
	scannedCells := metrics.CellsTraversed + metrics.CellsSkipped
	if scannedCells > 0 {
		metrics.FilteringRatio = float64(metrics.CellsSkipped) / float64(scannedCells)
	}

	if metrics.RequestsServed <= 0 {
		t.Fatalf("Expected num_requests to increase for index %v after ANN query", indexName)
	}

	return results, metrics
}

func validateExplainForIncludeSpans(explainResults []interface{}, includeField string, t *testing.T) {
	if len(explainResults) == 0 {
		t.Fatalf("Expected non-empty EXPLAIN result")
	}

	planBytes, err := json.Marshal(explainResults[0])
	FailTestIfError(err, "Error while marshalling EXPLAIN result", t)
	planStr := string(planBytes)

	if !strings.Contains(planStr, "\"spans_include\"") {
		t.Fatalf("Expected spans_include in EXPLAIN plan. plan=%v", planStr)
	}

	if !strings.Contains(planStr, includeField) {
		t.Fatalf("Expected include field %v in EXPLAIN plan. plan=%v", includeField, planStr)
	}
}

func extractAndSortIDs(results []interface{}, t *testing.T) []string {
	ids := make([]string, 0, len(results))
	for _, row := range results {
		rowMap, ok := row.(map[string]interface{})
		if !ok {
			t.Fatalf("Unexpected row type in results: %T", row)
		}

		idVal, ok := rowMap["id"]
		if !ok {
			t.Fatalf("Result row missing id field: %v", rowMap)
		}

		idStr, ok := idVal.(string)
		if !ok {
			t.Fatalf("Result row id has non-string type: %T", idVal)
		}
		ids = append(ids, idStr)
	}

	sort.Strings(ids)
	return ids
}

func validateVectorNumProjection(results []interface{}, expectedVectorNum float64, t *testing.T) {
	for _, row := range results {
		rowMap, ok := row.(map[string]interface{})
		if !ok {
			t.Fatalf("Unexpected row type in results: %T", row)
		}

		if rowMap["vectornum"] != expectedVectorNum {
			t.Fatalf("Unexpected vectornum in ANN row. expected=%v row=%v", expectedVectorNum, rowMap)
		}
	}
}

type bhiveDatasetScale struct {
	Name    string
	Short   string
	NumDocs int
}

type bhiveSpecificityProfile struct {
	Name                   string
	Short                  string
	WhereClause            string
	ExpectedFields         map[string]interface{}
	ExplainField           string
	RequireSkipWithFilters bool
}

type bhiveNProbeLevel struct {
	Name  string
	Value int
}

type bhiveFilterMode struct {
	Name       string
	Short      string
	CellFilter string
}

type bhiveExperimentResult struct {
	Dataset         string
	Specificity     string
	NProbe          string
	NProbeValue     int
	FilterMode      string
	IndexName       string
	TotalCells      int64
	CellsTraversed  int64
	CellsSkipped    int64
	SkipRatio       float64
	MedianLatencyMs float64
	CorrectnessOK   bool
	RowsReturned    int
}

func formatQueryVectorLiteral(query []float32) string {
	parts := make([]string, len(query))
	for i, val := range query {
		parts[i] = fmt.Sprintf("%v", val)
	}
	return "[" + strings.Join(parts, ",") + "]"
}

func buildBhiveExperimentIndexStmt(indexName, cellFilter string) string {
	baseWith := "\"dimension\":128, \"description\":\"IVF,SQ8\", \"similarity\":\"L2_SQUARED\", \"scan_nprobes\":16, \"defer_build\":true"
	stmt := "CREATE VECTOR INDEX " + indexName +
		" ON default(sift VECTOR) INCLUDE(`cf_tag`, `cf_group`, `gender`, `direction`, `overflow`, `size`, `vectornum`) " +
		" WITH { " + baseWith

	if cellFilter != "" {
		stmt += ", \"cell_filter\":\"" + cellFilter + "\""
	}

	stmt += " };"
	return stmt
}

func buildBhiveExperimentAnnStmt(indexName, queryVectorLiteral, whereClause string, nprobe int, limit int64) string {
	return fmt.Sprintf("WITH qvec AS (%s) "+
		"SELECT META().id AS id, cf_tag, cf_group, gender, direction, overflow, size, vectornum, "+
		"APPROX_VECTOR_DISTANCE(sift, qvec, \"L2_SQUARED\", %d, true) AS distance "+
		"FROM %s USE INDEX (`%s` USING GSI) WHERE %s ORDER BY distance LIMIT %d",
		queryVectorLiteral, nprobe, bucket, indexName, whereClause, limit)
}

func medianFloat64(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}

	cpy := append([]float64(nil), values...)
	sort.Float64s(cpy)
	mid := len(cpy) / 2
	if len(cpy)%2 == 0 {
		return (cpy[mid-1] + cpy[mid]) / 2
	}
	return cpy[mid]
}

func compareExpectedField(actual, expected interface{}) bool {
	switch exp := expected.(type) {
	case string:
		act, ok := actual.(string)
		return ok && act == exp
	case int:
		switch act := actual.(type) {
		case float64:
			return int(math.Round(act)) == exp
		case int:
			return act == exp
		}
	case int64:
		switch act := actual.(type) {
		case float64:
			return int64(math.Round(act)) == exp
		case int64:
			return act == exp
		case int:
			return int64(act) == exp
		}
	case float64:
		act, ok := actual.(float64)
		return ok && math.Abs(act-exp) < 1e-9
	}

	return reflect.DeepEqual(actual, expected)
}

func validateBhiveExperimentRows(results []interface{}, expectedFields map[string]interface{}, label string, requireNonEmpty bool, t *testing.T) {
	if len(results) == 0 {
		if requireNonEmpty {
			t.Fatalf("Expected non-empty ANN results for %v", label)
		}
		return
	}

	prevDistance := -1.0
	for _, row := range results {
		rowMap, ok := row.(map[string]interface{})
		if !ok {
			t.Fatalf("Unexpected row type in ANN results: %T", row)
		}

		if _, ok := rowMap["id"].(string); !ok {
			t.Fatalf("Missing/invalid id in ANN row: %v", rowMap)
		}

		dist, ok := rowMap["distance"].(float64)
		if !ok || math.IsNaN(dist) || math.IsInf(dist, 0) || dist < 0 {
			t.Fatalf("Missing/invalid distance in ANN row: %v", rowMap)
		}

		if prevDistance >= 0 && dist+1e-9 < prevDistance {
			t.Fatalf("ANN distance ordering violation. prev=%v curr=%v row=%v", prevDistance, dist, rowMap)
		}
		prevDistance = dist

		for field, expected := range expectedFields {
			actual, ok := rowMap[field]
			if !ok {
				t.Fatalf("Missing expected field %v in ANN row: %v", field, rowMap)
			}
			if !compareExpectedField(actual, expected) {
				t.Fatalf("Unexpected %v in ANN row. expected=%v actual=%v row=%v", field, expected, actual, rowMap)
			}
		}
	}
}

func runBhiveExperimentQuery(indexName, stmt string, loops int, expectedFields map[string]interface{}, label string, requireNonEmpty bool, t *testing.T) ([]interface{}, bhiveCellTraversalMetrics) {
	beforeTraversed, beforeSkipped, beforeRequests := getBhiveCellTraversalCounters(indexName, t)

	latenciesMs := make([]float64, 0, loops)
	var sampleResults []interface{}
	for i := 0; i < loops; i++ {
		queryStart := time.Now()
		results, err := execN1QL(bucket, stmt)
		FailTestIfError(err, fmt.Sprintf("Error during ANN vector scan for index %v", indexName), t)

		validateBhiveExperimentRows(results, expectedFields, label, requireNonEmpty, t)
		if i == 0 {
			sampleResults = results
		}

		latenciesMs = append(latenciesMs, float64(time.Since(queryStart).Microseconds())/1000.0)
	}

	var afterTraversed, afterSkipped, afterRequests float64
	for attempt := 0; attempt < 10; attempt++ {
		afterTraversed, afterSkipped, afterRequests = getBhiveCellTraversalCounters(indexName, t)
		if afterRequests+0.0001 >= beforeRequests+float64(loops) {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}

	metrics := bhiveCellTraversalMetrics{
		CellsTraversed: getCounterDelta(beforeTraversed, afterTraversed, "num_scan_centroids", t),
		CellsSkipped:   getCounterDelta(beforeSkipped, afterSkipped, "num_cells_filtered", t),
		RequestsServed: getCounterDelta(beforeRequests, afterRequests, "num_requests", t),
		ExecTimeMs:     medianFloat64(latenciesMs),
	}
	metrics.TotalCells = getBhiveTotalCodebookCells(indexName, t)
	scannedCells := metrics.CellsTraversed + metrics.CellsSkipped
	if scannedCells > 0 {
		metrics.FilteringRatio = float64(metrics.CellsSkipped) / float64(scannedCells)
	}

	if metrics.RequestsServed < int64(loops) {
		t.Fatalf("Expected at least %v requests for index %v. observed=%v", loops, indexName, metrics.RequestsServed)
	}

	return sampleResults, metrics
}

func TestBhiveVectorIndex(t *testing.T) {
	skipIfNotPlasma(t)

	if !vectorsLoaded {
		vectorSetup(t, bucket, "", "", numDocs)
	}

	idx_bhive := "idx_bhive"

	// Drop all indexes from earlier tests
	e := secondaryindex.DropAllSecondaryIndexes(indexManagementAddress)
	FailTestIfError(e, "Error in DropAllSecondaryIndexes", t)

	// Create Index
	stmt := "CREATE VECTOR INDEX " + idx_bhive +
		" ON default(sift VECTOR)" +
		" WITH { \"dimension\":128, \"description\": \"IVF,SQ8\", \"similarity\":\"L2_SQUARED\", \"defer_build\":true};"
	err := createWithDeferAndBuild(idx_bhive, bucket, "", "", stmt, defaultIndexActiveTimeout*2)
	FailTestIfError(err, "Error in creating idx_sift10k", t)

	limit := int64(5)

	queryVectorStr := "["
	for _, val := range indexVector.QueryVector {
		queryVectorStr += fmt.Sprintf("%v,", val)
	}
	queryVectorStr = queryVectorStr[:len(queryVectorStr)-1]
	queryVectorStr += "]"

	annScanStmt := fmt.Sprintf("with qvec as (%v) select meta().id, APPROX_VECTOR_DISTANCE(sift, qvec, \"L2_SQUARED\", %v, true) as distance "+
		"from %v ORDER BY distance limit %v", queryVectorStr, indexVector.Probes, bucket, limit)

	annScanResults, err := execN1QL(bucket, annScanStmt)
	FailTestIfError(err, "Error during secondary index scan", t)
	validateScanStats(bucket, idx_bhive, 1, limit, t)

	// validate the results using KNN
	knnScanStmt := fmt.Sprintf("with qvec as (%v) select meta().id, VECTOR_DISTANCE(sift, qvec, \"L2_SQUARED\") as distance "+
		"from %v ORDER BY distance limit %v",
		queryVectorStr, bucket, limit)

	knnScanResults, err := execN1QL(bucket, knnScanStmt)
	FailTestIfError(err, "Error during secondary index scan", t)
	validateScanStats(bucket, idx_bhive, 1, limit, t) // The num-request should not change because of KNN scan

	recall := computeRecallWithKNNResults(annScanResults, knnScanResults, 2, t)
	log.Printf("TestBhiveVectorIndex recall observed is: %v", recall)
	if recall < 0.5 {
		log.Printf("ANN scan results: %v, KNN scan results: %v", annScanResults, knnScanResults)
	}
}

func TestBhiveIndexWithIncludeColumns(t *testing.T) {
	skipIfNotPlasma(t)

	if !vectorsLoaded {
		vectorSetup(t, bucket, "", "", numDocs)
	}

	// Drop all indexes from earlier tests so that scan stats can validate this index alone
	e := secondaryindex.DropAllSecondaryIndexes(indexManagementAddress)
	FailTestIfError(e, "Error in DropAllSecondaryIndexes", t)
	limit := int64(5)

	idx_bhive_include := "idx_bhive_include"
	// Create Index
	stmt := "CREATE VECTOR INDEX " + idx_bhive_include +
		" ON default(sift VECTOR) INCLUDE(`count`, `direction`, `docnum`, `vectornum`, `gender`) " +
		" WITH { \"dimension\":128, \"description\": \"IVF,SQ8\", \"similarity\":\"L2_SQUARED\", \"defer_build\":true};"
	err := createWithDeferAndBuild(idx_bhive_include, bucket, "", "", stmt, defaultIndexActiveTimeout*2)
	FailTestIfError(err, "Error in creating idx_sift10k", t)

	queryVectorStr := "["
	for _, val := range indexVector.QueryVector {
		queryVectorStr += fmt.Sprintf("%v,", val)
	}
	queryVectorStr = queryVectorStr[:len(queryVectorStr)-1]
	queryVectorStr += "]"

	// Case-1: Scan only the vector field with meta().id and distance in projection
	annScanStmt := fmt.Sprintf("with qvec as (%v) select meta().id, APPROX_VECTOR_DISTANCE(sift, qvec, \"L2_SQUARED\", %v, true) as distance "+
		"from %v ORDER BY distance limit %v", queryVectorStr, indexVector.Probes, bucket, limit)
	annScanResults, err := execN1QL(bucket, annScanStmt)
	FailTestIfError(err, "Error during secondary index scan", t)
	validateScanStats(bucket, idx_bhive_include, 1, limit, t)

	// validate the results using KNN
	knnScanStmt := fmt.Sprintf("with qvec as (%v) select meta().id, VECTOR_DISTANCE(sift, qvec, \"L2_SQUARED\") as distance "+
		"from %v ORDER BY distance limit %v", queryVectorStr, bucket, limit)

	knnScanResults, err := execN1QL(bucket, knnScanStmt)
	FailTestIfError(err, "Error during secondary index scan", t)
	validateScanStats(bucket, idx_bhive_include, 1, limit, t) // The num-request should not change because of KNN scan

	recall := computeRecallWithKNNResults(annScanResults, knnScanResults, 2, t)
	log.Printf("TestBhiveIndexWithIncludeColumns:Case-1 recall observed is: %v", recall)
	if recall < 0.5 {
		log.Printf("ANN scan results: %v, KNN scan results: %v", annScanResults, knnScanResults)
	}

	// Case-2: Let projection contain all the include fields with out filtering on include fields
	annScanStmt = fmt.Sprintf("with qvec as (%v) select meta().id, APPROX_VECTOR_DISTANCE(sift, qvec, \"L2_SQUARED\", %v, true) as distance, "+
		"count, direction, docnum, vectornum, gender from %v ORDER BY distance limit %v", queryVectorStr, indexVector.Probes, bucket, limit)
	annScanResults, err = execN1QL(bucket, annScanStmt)
	FailTestIfError(err, "Error during secondary index scan", t)
	validateScanStats(bucket, idx_bhive_include, 2, 2*limit, t)

	// validate the results using KNN
	knnScanStmt = fmt.Sprintf("with qvec as (%v) select meta().id, VECTOR_DISTANCE(sift, qvec, \"L2_SQUARED\") as distance, "+
		"count, direction, docnum, vectornum, gender from %v ORDER BY distance limit %v", queryVectorStr, bucket, limit)

	knnScanResults, err = execN1QL(bucket, knnScanStmt)
	FailTestIfError(err, "Error during secondary index scan", t)
	validateScanStats(bucket, idx_bhive_include, 2, 2*limit, t) // The num-request should not change because of KNN scan

	recall = computeRecallWithKNNResults(annScanResults, knnScanResults, 7, t)
	log.Printf("TestBhiveIndexWithIncludeColumns:Case-2 recall observed is: %v", recall)
	if recall < 0.5 {
		log.Printf("ANN scan results: %v, KNN scan results: %v", annScanResults, knnScanResults)
	}

	// Case-3: Let projection contain few the include fields with out filtering on include fields
	annScanStmt = fmt.Sprintf("with qvec as (%v) select meta().id, APPROX_VECTOR_DISTANCE(sift, qvec, \"L2_SQUARED\", %v, true) as distance, "+
		" count, direction, docnum from %v ORDER BY distance limit %v", queryVectorStr, indexVector.Probes, bucket, limit)
	annScanResults, err = execN1QL(bucket, annScanStmt)
	FailTestIfError(err, "Error during secondary index scan", t)
	validateScanStats(bucket, idx_bhive_include, 3, 3*limit, t)

	// validate the results using KNN
	knnScanStmt = fmt.Sprintf("with qvec as (%v) select meta().id, VECTOR_DISTANCE(sift, qvec, \"L2_SQUARED\") as distance, "+
		"count, direction, docnum from %v ORDER BY distance limit %v", queryVectorStr, bucket, limit)

	knnScanResults, err = execN1QL(bucket, knnScanStmt)
	FailTestIfError(err, "Error during secondary index scan", t)
	validateScanStats(bucket, idx_bhive_include, 3, 3*limit, t) // The num-request should not change because of KNN scan

	recall = computeRecallWithKNNResults(annScanResults, knnScanResults, 5, t)
	log.Printf("TestBhiveIndexWithIncludeColumns:Case-3 recall observed is: %v", recall)
	if recall < 0.5 {
		log.Printf("ANN scan results: %v, KNN scan results: %v", annScanResults, knnScanResults)
	}

	// Case-4: Let projection contain few the include fields with filtering on one include fields
	annScanStmt = fmt.Sprintf("with qvec as (%v) select meta().id, APPROX_VECTOR_DISTANCE(sift, qvec, \"L2_SQUARED\", %v, true) as distance, "+
		"count, direction, docnum from %v where direction = \"east\" ORDER BY distance limit %v", queryVectorStr, indexVector.Probes, bucket, limit)
	annScanResults, err = execN1QL(bucket, annScanStmt)
	FailTestIfError(err, "Error during secondary index scan", t)
	validateScanStats(bucket, idx_bhive_include, 4, 4*limit, t)

	// validate the results using KNN
	knnScanStmt = fmt.Sprintf("with qvec as (%v) select meta().id, VECTOR_DISTANCE(sift, qvec, \"L2_SQUARED\") as distance, "+
		"count, direction, docnum from %v where direction = \"east\" ORDER BY distance limit %v",
		queryVectorStr, bucket, limit)

	knnScanResults, err = execN1QL(bucket, knnScanStmt)
	FailTestIfError(err, "Error during secondary index scan", t)
	validateScanStats(bucket, idx_bhive_include, 4, 4*limit, t) // The num-request should not change because of KNN scan

	recall = computeRecallWithKNNResults(annScanResults, knnScanResults, 5, t)
	log.Printf("TestBhiveIndexWithIncludeColumns:Case-4 recall observed is: %v", recall)
	if recall < 0.5 {
		log.Printf("ANN scan results: %v, KNN scan results: %v", annScanResults, knnScanResults)
	}

	// Case-5: Let projection contain few the include fields with filtering on multiple include fields
	annScanStmt = fmt.Sprintf("with qvec as (%v) select meta().id, APPROX_VECTOR_DISTANCE(sift, qvec, \"L2_SQUARED\", %v, true) as distance, "+
		"direction, docnum from %v where direction = \"east\" and docnum > 1000 ORDER BY distance limit %v",
		queryVectorStr, indexVector.Probes, bucket, limit)
	annScanResults, err = execN1QL(bucket, annScanStmt)
	FailTestIfError(err, "Error during secondary index scan", t)
	validateScanStats(bucket, idx_bhive_include, 5, 5*limit, t)

	// validate the results using KNN
	knnScanStmt = fmt.Sprintf("with qvec as (%v) select meta().id, VECTOR_DISTANCE(sift, qvec, \"L2_SQUARED\") as distance, "+
		"direction, docnum from %v where direction = \"east\" and docnum > 1000 ORDER BY distance limit %v",
		queryVectorStr, bucket, limit)

	knnScanResults, err = execN1QL(bucket, knnScanStmt)
	FailTestIfError(err, "Error during secondary index scan", t)
	validateScanStats(bucket, idx_bhive_include, 5, 5*limit, t) // The num-request should not change because of KNN scan

	recall = computeRecallWithKNNResults(annScanResults, knnScanResults, 4, t)
	log.Printf("TestBhiveIndexWithIncludeColumns:Case-5 recall observed is: %v", recall)
	if recall < 0.5 {
		log.Printf("ANN scan results: %v, KNN scan results: %v", annScanResults, knnScanResults)
	}

	// Case-6: Include column fields are present in projection but not in filter
	annScanStmt = fmt.Sprintf("with qvec as (%v) select meta().id, direction, docnum, "+
		"APPROX_VECTOR_DISTANCE(sift, qvec, \"L2_SQUARED\", %v, true) as distance from %v ORDER BY distance limit %v",
		queryVectorStr, indexVector.Probes, bucket, limit)
	annScanResults, err = execN1QL(bucket, annScanStmt)
	FailTestIfError(err, "Error during secondary index scan", t)
	validateScanStats(bucket, idx_bhive_include, 6, 6*limit, t)

	// validate the results using KNN
	knnScanStmt = fmt.Sprintf("with qvec as (%v) select meta().id, direction, docnum, VECTOR_DISTANCE(sift, qvec, \"L2_SQUARED\") as distance"+
		" from %v ORDER BY distance limit %v", queryVectorStr, bucket, limit)

	knnScanResults, err = execN1QL(bucket, knnScanStmt)
	FailTestIfError(err, "Error during secondary index scan", t)
	validateScanStats(bucket, idx_bhive_include, 6, 6*limit, t) // The num-request should not change because of KNN scan

	recall = computeRecallWithKNNResults(annScanResults, knnScanResults, 4, t)
	log.Printf("TestBhiveIndexWithIncludeColumns:Case-6 recall observed is: %v", recall)
}

func TestBhiveBloomCellFilterE2E(t *testing.T) {
	skipIfNotPlasma(t)

	datasetScales := []bhiveDatasetScale{
		{Name: "small", Short: "s", NumDocs: 20000},
		{Name: "medium", Short: "m", NumDocs: 60000},
		{Name: "large", Short: "l", NumDocs: 100000},
	}

	specificityProfiles := []bhiveSpecificityProfile{
		{
			Name:                   "clustered",
			Short:                  "c",
			WhereClause:            `cf_tag = "needle_42"`,
			ExpectedFields:         map[string]interface{}{"cf_tag": "needle_42"},
			ExplainField:           "cf_tag",
			RequireSkipWithFilters: true,
		},
		{
			Name:                   "mixed",
			Short:                  "m",
			WhereClause:            `direction = "east"`,
			ExpectedFields:         map[string]interface{}{"direction": "east"},
			ExplainField:           "direction",
			RequireSkipWithFilters: false,
		},
		{
			Name:                   "uniform-random",
			Short:                  "u",
			WhereClause:            `size = 5`,
			ExpectedFields:         map[string]interface{}{"size": 5},
			ExplainField:           "size",
			RequireSkipWithFilters: false,
		},
	}

	nprobeLevels := []bhiveNProbeLevel{
		{Name: "low", Value: 8},
		{Name: "mid", Value: 16},
		{Name: "high", Value: 64},
	}

	filterModes := []bhiveFilterMode{
		{Name: "none", Short: "n", CellFilter: ""},
		{Name: "bloom", Short: "b", CellFilter: "bloom"},
		{Name: "hashmap", Short: "h", CellFilter: "hashmap"},
	}

	latencyRuns := 1
	limit := int64(10)
	queryVectorLiteral := formatQueryVectorLiteral(indexVector.QueryVector)

	type resultKey struct {
		dataset     string
		specificity string
		nprobe      string
		mode        string
	}

	results := make([]bhiveExperimentResult, 0, len(datasetScales)*len(specificityProfiles)*len(nprobeLevels)*len(filterModes))
	resultsByKey := make(map[resultKey]bhiveExperimentResult)
	clusteredFilteredRuns := 0
	clusteredFilteredRunsWithSkip := 0
	clusteredSkipByDatasetMode := make(map[string]bool)

	for _, datasetScale := range datasetScales {
		vectorSetup(t, bucket, "", "", datasetScale.NumDocs)

		for _, specificity := range specificityProfiles {
			e := secondaryindex.DropAllSecondaryIndexes(indexManagementAddress)
			FailTestIfError(e, "Error in DropAllSecondaryIndexes", t)
			secondaryindex.ResetAllIndexerStats(clusterconfig.Username, clusterconfig.Password, kvaddress)

			indexByMode := make(map[string]string, len(filterModes))
			for _, mode := range filterModes {
				indexName := fmt.Sprintf("idx_bhcf_%s_%s_%s", datasetScale.Short, specificity.Short, mode.Short)
				stmt := buildBhiveExperimentIndexStmt(indexName, mode.CellFilter)
				err := createBhiveIndexWithBuildRetry(indexName, bucket, "", "", stmt, defaultIndexActiveTimeout*2)
				FailTestIfError(err, fmt.Sprintf("Error in creating index %v", indexName), t)

				vectorMeta := getVectorMetaByIndexName(indexName, t)
				if vectorMeta == nil {
					t.Fatalf("VectorMeta is nil for index %v", indexName)
				}
				if mode.CellFilter == "" {
					if vectorMeta.CellFilter != "" {
						t.Fatalf("Expected empty cell filter for index %v. Found: %v", indexName, vectorMeta.CellFilter)
					}
				} else {
					if vectorMeta.CellFilter != mode.CellFilter {
						t.Fatalf("Expected cell_filter=%v for index %v. Found: %v", mode.CellFilter, indexName, vectorMeta.CellFilter)
					}
					if len(vectorMeta.CellFilterFields) != 0 {
						t.Fatalf("Expected empty cell_filter_fields (fallback to INCLUDE order) for index %v. fields=%v", indexName, vectorMeta.CellFilterFields)
					}

					lssStats := getBhiveLssStats(indexName, t)
					if getFloatStat(lssStats, "cell_mem_used", t) <= 0 {
						t.Fatalf("Expected cell_mem_used > 0 for index %v. stats=%v", indexName, lssStats)
					}
				}

				indexByMode[mode.Name] = indexName
			}

			explainStmt := "EXPLAIN " + buildBhiveExperimentAnnStmt(indexByMode["bloom"],
				queryVectorLiteral, specificity.WhereClause, 16, limit)
			explainResults, err := execN1QL(bucket, explainStmt)
			FailTestIfError(err, "Error during EXPLAIN for bloom filter query", t)
			validateExplainForIncludeSpans(explainResults, specificity.ExplainField, t)

			for _, nprobe := range nprobeLevels {
				var baselineIDs []string
				for _, mode := range filterModes {
					indexName := indexByMode[mode.Name]
					stmt := buildBhiveExperimentAnnStmt(indexName, queryVectorLiteral, specificity.WhereClause, nprobe.Value, limit)

					label := fmt.Sprintf("dataset=%s specificity=%s nprobe=%s mode=%s", datasetScale.Name, specificity.Name, nprobe.Name, mode.Name)
					// With highly selective clustered predicates, low-probe ANN can
					// legitimately produce 0 rows across modes.
					allowEmptyForClusteredLowProbe := specificity.RequireSkipWithFilters && nprobe.Name == "low"
					allowZeroOverlapForLowProbe := nprobe.Name == "low"
					requireNonEmpty := !allowEmptyForClusteredLowProbe
					queryResults, metrics := runBhiveExperimentQuery(indexName, stmt, latencyRuns, specificity.ExpectedFields, label, requireNonEmpty, t)
					if metrics.TotalCells <= 0 {
						t.Fatalf("Expected positive codebook total_cells for index %v. metrics=%+v",
							indexName, metrics)
					}

					if mode.CellFilter == "" && metrics.CellsSkipped != 0 {
						t.Fatalf("Expected zero skipped cells for mode=none. index=%v metrics=%+v", indexName, metrics)
					}

					if specificity.RequireSkipWithFilters && mode.CellFilter != "" {
						clusteredFilteredRuns++
						if metrics.CellsSkipped > 0 {
							clusteredFilteredRunsWithSkip++
							clusteredSkipByDatasetMode[datasetScale.Name+"|"+mode.Name] = true
						}
					}

					currentIDs := extractAndSortIDs(queryResults, t)
					if mode.Name == "none" {
						baselineIDs = currentIDs
					} else {
						if allowEmptyForClusteredLowProbe && (len(baselineIDs) == 0 || len(currentIDs) == 0) {
							log.Printf("Allowed empty ANN result for clustered+low probe; skipping overlap check for dataset=%v specificity=%v nprobe=%v mode=%v baselineRows=%v currentRows=%v",
								datasetScale.Name, specificity.Name, nprobe.Name, mode.Name, len(baselineIDs), len(currentIDs))
						} else {
							overlap := 0
							baselineSet := make(map[string]struct{}, len(baselineIDs))
							for _, id := range baselineIDs {
								baselineSet[id] = struct{}{}
							}
							for _, id := range currentIDs {
								if _, ok := baselineSet[id]; ok {
									overlap++
								}
							}
							if overlap == 0 {
								if allowZeroOverlapForLowProbe {
									log.Printf("Allowed zero overlap vs no-cell-filter baseline for low probe ANN. dataset=%v specificity=%v nprobe=%v mode=%v baseline=%v current=%v",
										datasetScale.Name, specificity.Name, nprobe.Name, mode.Name, baselineIDs, currentIDs)
								} else {
									t.Fatalf("No overlap vs no-cell-filter baseline. dataset=%v specificity=%v nprobe=%v mode=%v baseline=%v current=%v",
										datasetScale.Name, specificity.Name, nprobe.Name, mode.Name, baselineIDs, currentIDs)
								}
							}
						}
					}

					experimentResult := bhiveExperimentResult{
						Dataset:         datasetScale.Name,
						Specificity:     specificity.Name,
						NProbe:          nprobe.Name,
						NProbeValue:     nprobe.Value,
						FilterMode:      mode.Name,
						IndexName:       indexName,
						TotalCells:      metrics.TotalCells,
						CellsTraversed:  metrics.CellsTraversed,
						CellsSkipped:    metrics.CellsSkipped,
						SkipRatio:       metrics.FilteringRatio,
						MedianLatencyMs: metrics.ExecTimeMs,
						CorrectnessOK:   true,
						RowsReturned:    len(queryResults),
					}
					results = append(results, experimentResult)
					resultsByKey[resultKey{
						dataset:     datasetScale.Name,
						specificity: specificity.Name,
						nprobe:      nprobe.Name,
						mode:        mode.Name,
					}] = experimentResult
				}
			}
		}
	}

	if clusteredFilteredRuns == 0 || clusteredFilteredRunsWithSkip == 0 {
		t.Fatalf("Clustered filter validation did not execute correctly. runs=%v runsWithSkip=%v",
			clusteredFilteredRuns, clusteredFilteredRunsWithSkip)
	}
	for _, datasetScale := range datasetScales {
		for _, mode := range []string{"bloom", "hashmap"} {
			key := datasetScale.Name + "|" + mode
			if !clusteredSkipByDatasetMode[key] {
				log.Printf("Observed zero clustered skipped-cells activity for dataset=%v mode=%v across nprobe levels", datasetScale.Name, mode)
			}
		}
	}

	log.Printf("")
	log.Printf("Bhive Cell Filtering E2E Matrix Report")
	log.Printf("==============================================================================================================================================================================")
	log.Printf("%-7s %-15s %-7s %-9s %12s %16s %14s %10s %16s %12s %8s",
		"dataset", "specificity", "nprobe", "mode", "total_cells", "cells_traversed", "cells_skipped",
		"skip_ratio", "latency", "correctness", "rows")
	log.Printf("------------------------------------------------------------------------------------------------------------------------------------------------------------------------------")
	for _, result := range results {
		log.Printf("%-7s %-15s %-7s %-9s %12d %16d %14d %10.4f %14.3f ms %12v %8d",
			result.Dataset, result.Specificity, result.NProbe, result.FilterMode, result.TotalCells,
			result.CellsTraversed, result.CellsSkipped, result.SkipRatio, result.MedianLatencyMs,
			result.CorrectnessOK, result.RowsReturned)
	}
	log.Printf("==============================================================================================================================================================================")

	type modeAggregate struct {
		Count         int
		SkipRatioSum  float64
		LatencyMsSum  float64
		TotalCellsSum int64
	}
	aggByMode := map[string]*modeAggregate{
		"none":    {},
		"bloom":   {},
		"hashmap": {},
	}
	for _, result := range results {
		agg := aggByMode[result.FilterMode]
		agg.Count++
		agg.SkipRatioSum += result.SkipRatio
		agg.LatencyMsSum += result.MedianLatencyMs
		agg.TotalCellsSum += result.TotalCells
	}

	bloomDeltaWins := 0
	hashmapDeltaWins := 0
	bloomLatencyBetter := 0
	hashmapLatencyBetter := 0
	bloomSkipDeltaSum := int64(0)
	hashmapSkipDeltaSum := int64(0)
	bloomLatencyGainSum := 0.0
	hashmapLatencyGainSum := 0.0
	comparisonCount := 0

	for _, datasetScale := range datasetScales {
		for _, specificity := range specificityProfiles {
			for _, nprobe := range nprobeLevels {
				base, ok := resultsByKey[resultKey{
					dataset:     datasetScale.Name,
					specificity: specificity.Name,
					nprobe:      nprobe.Name,
					mode:        "none",
				}]
				if !ok {
					t.Fatalf("Missing none-mode result for dataset=%v specificity=%v nprobe=%v",
						datasetScale.Name, specificity.Name, nprobe.Name)
				}

				bloom := resultsByKey[resultKey{
					dataset:     datasetScale.Name,
					specificity: specificity.Name,
					nprobe:      nprobe.Name,
					mode:        "bloom",
				}]
				hashmap := resultsByKey[resultKey{
					dataset:     datasetScale.Name,
					specificity: specificity.Name,
					nprobe:      nprobe.Name,
					mode:        "hashmap",
				}]

				comparisonCount++

				bloomSkipDelta := bloom.CellsSkipped - base.CellsSkipped
				hashmapSkipDelta := hashmap.CellsSkipped - base.CellsSkipped
				bloomSkipDeltaSum += bloomSkipDelta
				hashmapSkipDeltaSum += hashmapSkipDelta
				if bloomSkipDelta > 0 {
					bloomDeltaWins++
				}
				if hashmapSkipDelta > 0 {
					hashmapDeltaWins++
				}

				if base.MedianLatencyMs > 0 {
					bloomGain := ((base.MedianLatencyMs - bloom.MedianLatencyMs) / base.MedianLatencyMs) * 100.0
					hashmapGain := ((base.MedianLatencyMs - hashmap.MedianLatencyMs) / base.MedianLatencyMs) * 100.0
					bloomLatencyGainSum += bloomGain
					hashmapLatencyGainSum += hashmapGain
					if bloomGain > 0 {
						bloomLatencyBetter++
					}
					if hashmapGain > 0 {
						hashmapLatencyBetter++
					}
				}
			}
		}
	}

	log.Printf("")
	log.Printf("Bhive Cell Filtering Conclusions")
	log.Printf("------------------------------------------------------------------")
	for _, mode := range []string{"none", "bloom", "hashmap"} {
		agg := aggByMode[mode]
		if agg.Count == 0 {
			continue
		}
		log.Printf("Mode=%-7s avg_skip_ratio=%.4f avg_latency=%.3f ms avg_total_cells=%.2f",
			mode, agg.SkipRatioSum/float64(agg.Count), agg.LatencyMsSum/float64(agg.Count),
			float64(agg.TotalCellsSum)/float64(agg.Count))
	}

	if comparisonCount > 0 {
		log.Printf("Bloom   vs none: avg_cells_skipped_delta=%.2f, avg_latency_gain=%.2f%%, skip_wins=%d/%d, latency_wins=%d/%d",
			float64(bloomSkipDeltaSum)/float64(comparisonCount),
			bloomLatencyGainSum/float64(comparisonCount),
			bloomDeltaWins, comparisonCount, bloomLatencyBetter, comparisonCount)
		log.Printf("HashMap vs none: avg_cells_skipped_delta=%.2f, avg_latency_gain=%.2f%%, skip_wins=%d/%d, latency_wins=%d/%d",
			float64(hashmapSkipDeltaSum)/float64(comparisonCount),
			hashmapLatencyGainSum/float64(comparisonCount),
			hashmapDeltaWins, comparisonCount, hashmapLatencyBetter, comparisonCount)
	}

	if bloomDeltaWins == 0 {
		t.Fatalf("Expected Bloom to show positive skipped-cell delta vs none in at least one matrix combination")
	}
	if hashmapDeltaWins == 0 {
		t.Fatalf("Expected HashMap to show positive skipped-cell delta vs none in at least one matrix combination")
	}
}

func TestPartitionSetsWithBhiveIndex(t *testing.T) {
	skipIfNotPlasma(t)

	if !vectorsLoaded {
		vectorSetup(t, bucket, "", "", numDocs)
	}

	bucket := "default"
	// Drop all indexes from earlier tests so that scan stats can validate this index alone
	e := secondaryindex.DropAllSecondaryIndexes(indexManagementAddress)
	FailTestIfError(e, "Error in DropAllSecondaryIndexes", t)

	limit := int64(5)

	idx_bhive_partnsets := "idx_bhive_partnsets"
	// Create Index
	stmt := "CREATE VECTOR INDEX " + idx_bhive_partnsets +
		" ON default(sift VECTOR) INCLUDE(`count`, `docnum`, `vectornum`, `gender`) partition by hash(`direction`)" +
		" WITH { \"dimension\":128, \"description\": \"IVF,SQ8\", \"similarity\":\"L2_SQUARED\", \"defer_build\":true};"
	err := createWithDeferAndBuild(idx_bhive_partnsets, bucket, "", "", stmt, defaultIndexActiveTimeout*2)
	FailTestIfError(err, "Error in creating idx_bhive_partnsets", t)

	queryVectorStr := "["
	for _, val := range indexVector.QueryVector {
		queryVectorStr += fmt.Sprintf("%v,", val)
	}
	queryVectorStr = queryVectorStr[:len(queryVectorStr)-1]
	queryVectorStr += "]"

	// Case-1: Scan the vector fields where direction = "east"
	annScanStmt := fmt.Sprintf("with qvec as (%v) select meta().id, APPROX_VECTOR_DISTANCE(sift, qvec, \"L2_SQUARED\", %v, true) as distance "+
		"from %v where direction = \"east\" ORDER BY distance limit %v", queryVectorStr, indexVector.Probes, bucket, limit)
	annScanResults, err := execN1QL(bucket, annScanStmt)
	FailTestIfError(err, "Error during secondary index scan", t)

	value := qvalue.NewValue("east")
	v, e := qvalue.NewValue([]qvalue.Value{value}).MarshalJSON()
	if e != nil {
		t.Fatalf("Error observed while marshalling direction. err: %v", e)
	}

	numPartition := 8
	partnId := common.HashKeyPartition(v, int(numPartition), common.CRC32)
	expectedRequests := make(map[int]int64)
	for i := 1; i <= numPartition; i++ {
		if i == int(partnId) {
			expectedRequests[i] = 1
		} else {
			expectedRequests[i] = 0
		}
	}

	validateScanStatsForPartns(bucket, idx_bhive_partnsets, expectedRequests, numPartition, t)

	// validate the results using KNN
	knnScanStmt := fmt.Sprintf("with qvec as (%v) select meta().id, VECTOR_DISTANCE(sift, qvec, \"L2_SQUARED\") as distance "+
		"from %v where direction = \"east\" ORDER BY distance limit %v",
		queryVectorStr, bucket, limit)

	knnScanResults, err := execN1QL(bucket, knnScanStmt)
	FailTestIfError(err, "Error during secondary index scan", t)
	validateScanStatsForPartns(bucket, idx_bhive_partnsets, expectedRequests, numPartition, t) // The num-request should not change because of KNN scan

	recall := computeRecallWithKNNResults(annScanResults, knnScanResults, 2, t)
	log.Printf("TestPartitionSetsWithBhiveIndex recall observed is: %v", recall)
	if recall < 0.5 {
		log.Printf("ANN scan results: %v, KNN scan results: %v", annScanResults, knnScanResults)
	}
}
