package service;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.*;
import entities.DataRecord;
import io.quarkus.logging.Log;
import io.quarkus.runtime.Startup;
import io.quarkus.runtime.annotations.RegisterForReflection;
import jakarta.annotation.PostConstruct;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.CompletionStage;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

/**
 * ScyllaDB service replacing HBaseService.
 *
 * Schema
 * ------
 * Primary key: (flow_id, time_bucket) — partition
 * created_at DESC, id — clustering
 *
 * time_bucket is a daily string "yyyy-MM-dd" derived from created_at.
 * It keeps partitions bounded at high throughput (one partition per flow per
 * day).
 * Adjust BUCKET_FORMATTER to "yyyy-MM" for weekly/monthly if per-day volume is
 * low.
 *
 * Query patterns supported
 * ------------------------
 * 1. get(flowId, startTime, endTime) — range by flow + time [primary,
 * data_records]
 * 2. get(startTime, endTime) — global time range fan-out [data_records_by_time]
 * 3. put(DataRecord) — async dual-write to both tables
 * 4. putSync(DataRecord) — sync dual-write (migration / testing)
 * 5. delete(DataRecord) — delete from data_records (add mirror if needed)
 *
 * Keyspace note
 * -------------
 * The keyspace must exist before this service starts. Create it once:
 * CREATE KEYSPACE IF NOT EXISTS <keyspace>
 * WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 3};
 * The quarkus.cassandra.keyspace property then points the driver at it.
 */
@Startup
@ApplicationScoped
public class ScyllaService {

    // Bucket granularity — change to "yyyy-MM" for monthly buckets
    private static final DateTimeFormatter BUCKET_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd")
            .withZone(ZoneOffset.UTC);

    @Inject
    CqlSession session;

    // ── Prepared statements ────────────────────────────────────────────────

    private PreparedStatement psInsert;
    private PreparedStatement psInsertByTime;
    private PreparedStatement psRangeByFlow;
    private PreparedStatement psRangeGlobal;
    private PreparedStatement psDeleteByKey;

    // ── Startup ────────────────────────────────────────────────────────────

    @PostConstruct
    void init() {
        prepareStatements();
        Log.info("ScyllaService ready.");
    }

    private void prepareStatements() {
        psInsert = session.prepare("""
                    INSERT INTO data_records
                        (flow_id, time_bucket, created_at, created_by, id,
                         source, model_name, author, language,
                         target, tags, actions)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """);

        psInsertByTime = session.prepare("""
                    INSERT INTO data_records_by_time
                        (time_bucket, created_at, created_by, id,
                         flow_id, source, model_name, author, language,
                         target, tags, actions)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """);

        // Range query within a single (flow_id, time_bucket) partition.
        // Call per bucket and merge results for multi-bucket spans.
        psRangeByFlow = session.prepare("""
                    SELECT * FROM data_records
                    WHERE flow_id   = ?
                      AND time_bucket  = ?
                      AND created_at  >= ?
                      AND created_at  <= ?
                """);

        psRangeGlobal = session.prepare("""
                    SELECT * FROM data_records_by_time
                    WHERE time_bucket = ?
                      AND created_at >= ?
                      AND created_at <= ?
                """);

        psDeleteByKey = session.prepare("""
                    DELETE FROM data_records
                    WHERE flow_id  = ?
                      AND time_bucket = ?
                      AND created_at  = ?
                      AND id          = ?
                """);
    }

    // ── Write ──────────────────────────────────────────────────────────────

    /**
     * Async insert — preferred for the high-throughput write path from Kafka/Flink.
     * Dual-writes to both data_records and data_records_by_time atomically via
     * a logged batch. Logged batch is appropriate here because it spans two
     * partitions
     * and we want both writes to succeed or both to be retried.
     */
    public CompletionStage<AsyncResultSet> put(DataRecord r) {
        return session.executeAsync(buildDualWriteBatch(r));
    }

    /**
     * Synchronous insert — use for migration jobs or tests.
     */
    public DataRecord putSync(DataRecord r) {
        session.execute(buildDualWriteBatch(r));
        return r;
    }

    /**
     * Async batch insert for a list of records.
     * Groups by partition within each table so unlogged batches stay safe,
     * then wraps everything in a logged batch for cross-table durability.
     */
    public CompletionStage<AsyncResultSet> putBatch(List<DataRecord> records) {
        BatchStatementBuilder batch = BatchStatement.builder(DefaultBatchType.LOGGED);
        for (DataRecord r : records) {
            batch.addStatement(buildInsertStatement(r));
            batch.addStatement(buildInsertByTimeStatement(r));
        }
        return session.executeAsync(batch.build());
    }

    private BatchStatement buildDualWriteBatch(DataRecord r) {
        return BatchStatement.builder(DefaultBatchType.LOGGED)
                .addStatement(buildInsertStatement(r))
                .addStatement(buildInsertByTimeStatement(r))
                .build();
    }

    private BoundStatement buildInsertStatement(DataRecord r) {
        return psInsert.bind(r.flowId,
                toBucket(r.createdAt),
                r.createdAt,
                r.createdBy,
                r.id,
                r.source,
                r.modelName,
                r.author,
                r.language,
                r.target,
                r.tags,
                r.actions);
    }

    private BoundStatement buildInsertByTimeStatement(DataRecord r) {
        return psInsertByTime.bind(toBucket(r.createdAt),
                r.createdAt,
                r.createdBy,
                r.id,
                r.flowId,
                r.source,
                r.modelName,
                r.author,
                r.language,
                r.target,
                r.tags,
                r.actions);
    }

    // ── Read ───────────────────────────────────────────────────────────────

    /**
     * Primary query: records for a specific flow within a time range.
     * Fans out across daily buckets so the caller doesn't need to think about
     * bucketing.
     * Results are returned sorted by created_at DESC (matches clustering order).
     */
    public List<DataRecord> get(String flowId, long startTime, long endTime) {
        List<String> buckets = bucketsInRange(startTime, endTime);

        return buckets.parallelStream()
                .flatMap(bucket -> {
                    ResultSet rs = session.execute(
                            psRangeByFlow.bind(flowId, bucket, startTime, endTime));
                    return StreamSupport.stream(rs.spliterator(), false)
                            .map(ScyllaService::rowToRecord);
                })
                .sorted(Comparator.comparingLong((DataRecord r) -> r.createdAt).reversed())
                .collect(Collectors.toList());
    }

    /**
     * Convenience overload accepting Date objects (matches QueryService API).
     */
    public List<DataRecord> get(String flowId, Date startDate, Date endDate) {
        return get(flowId, startDate.getTime(), endDate.getTime());
    }

    /**
     * Global time-range query across all flows.
     * Reads from data_records_by_time, fanning out across daily buckets.
     * Results are merged and sorted by created_at DESC.
     */
    public List<DataRecord> get(long startTime, long endTime) {
        List<String> buckets = bucketsInRange(startTime, endTime);

        return buckets.parallelStream()
                .flatMap(bucket -> {
                    ResultSet rs = session.execute(
                            psRangeGlobal.bind(bucket, startTime, endTime));
                    return StreamSupport.stream(rs.spliterator(), false)
                            .map(ScyllaService::rowToRecord);
                })
                .sorted(Comparator.comparingLong((DataRecord r) -> r.createdAt).reversed())
                .collect(Collectors.toList());
    }

    public List<DataRecord> get(Date startDate, Date endDate) {
        return get(startDate.getTime(), endDate.getTime());
    }

    @RegisterForReflection
    public class PagedResult {
        public List<DataRecord> data; // record olan isim data yapıldı
        public String nextPageState;

        public PagedResult(List<DataRecord> data, String nextPageState) {
            this.data = data;
            this.nextPageState = nextPageState;
        }
    }

    public PagedResult getPagedRecords(String flowId, Long startTime, Long endTime, int pageSize, String pageState) {
        long end = (endTime != null) ? endTime : System.currentTimeMillis();

        boolean hasflow = (flowId != null && !flowId.trim().isEmpty());
        long defaultWindow = hasflow ? 86_400_000L : 3_600_000L;
        long start = (startTime != null) ? startTime : (end - defaultWindow);

        List<String> buckets = bucketsInRange(start, end);
        List<DataRecord> aggregatedRecords = new ArrayList<>();
        String finalNextPageState = null;

        for (String bucket : buckets) {
            PagedResult chunk;
            if (hasflow) {
                chunk = fetchRecordsByFlow(flowId, bucket, start, end, pageSize, pageState);
            } else {
                chunk = fetchGlobalRecords(bucket, start, end, pageSize, pageState);
            }

            // 2. ADIM: Artık chunk.data dedigimizde derleme hatası vermeyecektir
            if (chunk.data != null) {
                aggregatedRecords.addAll(chunk.data);
            }

            if (chunk.nextPageState != null) {
                finalNextPageState = chunk.nextPageState;
            }

            if (aggregatedRecords.size() >= pageSize) {
                aggregatedRecords = aggregatedRecords.subList(0, pageSize);
                break;
            }
        }

        return new PagedResult(aggregatedRecords, finalNextPageState);
    }

    private PagedResult fetchRecordsByFlow(String flowId, String bucket, long start, long end, int pageSize,
            String pageState) {
        List<DataRecord> records = new ArrayList<>();

        BoundStatement bs = psRangeByFlow.bind(flowId, bucket, start, end);
        bs = bs.setPageSize(pageSize);

        if (pageState != null && !pageState.isEmpty()) {
            // API'den gelen Hex string'i ByteBuffer'a çevirip doğrudan setPagingState'e
            // veriyoruz
            java.nio.ByteBuffer buffer = com.datastax.oss.protocol.internal.util.Bytes.fromHexString(pageState);
            bs = bs.setPagingState(buffer);
        }

        ResultSet rs = session.execute(bs);
        int available = rs.getAvailableWithoutFetching();
        for (int i = 0; i < available; i++) {
            records.add(rowToRecord(rs.one()));
        }

        String nextPageState = null;
        // Doğrudan ham ByteBuffer olarak yakalıyoruz
        java.nio.ByteBuffer rawState = rs.getExecutionInfo().getPagingState();
        if (rawState != null) {
            // ByteBuffer'ı güvenli Hex String formatına dönüştürüyoruz
            nextPageState = com.datastax.oss.protocol.internal.util.Bytes.toHexString(rawState);
        }

        return new PagedResult(records, nextPageState);
    }

    private PagedResult fetchGlobalRecords(String bucket, long start, long end, int pageSize, String pageState) {
        List<DataRecord> records = new ArrayList<>();

        BoundStatement bs = psRangeGlobal.bind(bucket, start, end);
        bs = bs.setPageSize(pageSize);

        if (pageState != null && !pageState.isEmpty()) {
            java.nio.ByteBuffer buffer = com.datastax.oss.protocol.internal.util.Bytes.fromHexString(pageState);
            bs = bs.setPagingState(buffer);
        }

        ResultSet rs = session.execute(bs);
        int available = rs.getAvailableWithoutFetching();
        for (int i = 0; i < available; i++) {
            records.add(rowToRecord(rs.one()));
        }

        String nextPageState = null;
        java.nio.ByteBuffer rawState = rs.getExecutionInfo().getPagingState();
        if (rawState != null) {
            nextPageState = com.datastax.oss.protocol.internal.util.Bytes.toHexString(rawState);
        }

        return new PagedResult(records, nextPageState);
    }

    // ── Delete ─────────────────────────────────────────────────────────────

    public void delete(DataRecord r) {
        session.execute(psDeleteByKey.bind(r.flowId,
                toBucket(r.createdAt),
                r.createdAt,
                r.id));
    }

    // ── Helpers ────────────────────────────────────────────────────────────

    /**
     * Converts epoch millis to a daily bucket string, e.g. "2024-01-15".
     * Adjust BUCKET_FORMATTER above to change granularity.
     */
    static String toBucket(long epochMillis) {
        return BUCKET_FORMATTER.format(Instant.ofEpochMilli(epochMillis));
    }

    /**
     * Returns every daily bucket string that overlaps with [startTime, endTime].
     * Inclusive on both ends.
     */
    static List<String> bucketsInRange(long startTime, long endTime) {
        List<String> buckets = new ArrayList<>();
        // Truncate startTime to the start of its day (UTC) to avoid missing the first
        // bucket
        long cursor = Instant.ofEpochMilli(startTime)
                .atOffset(ZoneOffset.UTC)
                .toLocalDate()
                .atStartOfDay(ZoneOffset.UTC)
                .toInstant()
                .toEpochMilli();

        while (cursor <= endTime) {
            buckets.add(BUCKET_FORMATTER.format(Instant.ofEpochMilli(cursor)));
            cursor += 86_400_000L; // advance one day
        }
        return buckets;
    }

    /**
     * Maps a CQL Row to a DataRecord. Nulls are handled gracefully for
     * optional fields (target, source, etc.).
     */
    private static DataRecord rowToRecord(Row row) {
        DataRecord r = new DataRecord();
        r.id = row.getString("id");
        r.flowId = row.getString("flow_id");
        r.createdAt = row.getLong("created_at");
        r.source = row.getString("source");
        r.modelName = row.getString("model_name");
        r.author = row.getString("author");
        r.language = row.getString("language");
        r.target = row.getString("target");

        Set<String> tags = row.getSet("tags", String.class);
        if (tags != null)
            r.tags.addAll(tags);

        return r;
    }
}