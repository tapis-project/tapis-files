package edu.utexas.tacc.tapis.files.lib.dao;

import edu.utexas.tacc.tapis.files.gen.jooq.tables.records.TransferTasksRecord;

import java.time.OffsetDateTime;
import java.util.UUID;

import static edu.utexas.tacc.tapis.files.gen.jooq.tables.TransferTasks.TRANSFER_TASKS;

/**
 * Query against the {@code transfer_tasks} table, which holds top tasks (one per transfer
 * request). Run it with {@link FilesDAOHelper}.
 */
public class TopTaskQuery extends QueryBuilder<TransferTasksRecord> {
    /** Sort by the time the top task was created. */
    public static SortableField<TransferTasksRecord, OffsetDateTime> SORT_FIELD_CREATED =
            new SortableField<TransferTasksRecord, OffsetDateTime>(TRANSFER_TASKS.CREATED);

    /** Filter on the top task id. */
    public static final ComparableField<TransferTasksRecord, Integer> COMPARE_FIELD_ID =
            new ComparableField(TRANSFER_TASKS.ID);
    /** Filter on the top task UUID. */
    public static final ComparableField<TransferTasksRecord, UUID> COMPARE_FIELD_UUID =
            new ComparableField(TRANSFER_TASKS.UUID);
    /** Filter on the top task status (a {@code TransferTaskStatus} name). */
    public static final ComparableField<TransferTasksRecord, String> COMPARE_FIELD_STATUS =
            new ComparableField(TRANSFER_TASKS.STATUS);

    /** Creates a query that matches every top task until a condition is set. */
    public TopTaskQuery() {
        super(TRANSFER_TASKS);
    }
}
