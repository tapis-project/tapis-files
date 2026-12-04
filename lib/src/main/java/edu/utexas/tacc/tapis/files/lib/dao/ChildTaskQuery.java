package edu.utexas.tacc.tapis.files.lib.dao;

import edu.utexas.tacc.tapis.files.gen.jooq.tables.records.TransferTasksChildRecord;

import java.time.OffsetDateTime;
import java.util.UUID;

import static edu.utexas.tacc.tapis.files.gen.jooq.tables.TransferTasksChild.TRANSFER_TASKS_CHILD;

/**
 * Query against the {@code transfer_tasks_child} table, which holds child tasks (one per file
 * to transfer). Run it with {@link FilesDAOHelper}.
 */
public class ChildTaskQuery extends QueryBuilder<TransferTasksChildRecord> {
    /** Sort by the time the child task was created. */
    public static SortableField<TransferTasksChildRecord, OffsetDateTime> SORT_FIELD_CREATED =
            new SortableField<TransferTasksChildRecord, OffsetDateTime>(TRANSFER_TASKS_CHILD.CREATED);

    /** Filter on the child task id. */
    public static final ComparableField<TransferTasksChildRecord, Integer> COMPARE_FIELD_ID =
            new ComparableField<>(TRANSFER_TASKS_CHILD.ID);
    /** Filter on the child task status (a {@code TransferTaskStatus} name). */
    public static final ComparableField<TransferTasksChildRecord, String> COMPARE_FIELD_STATUS =
            new ComparableField<>(TRANSFER_TASKS_CHILD.STATUS);
    /** Filter on the id of the top task this child task belongs to. */
    public static final ComparableField<TransferTasksChildRecord, Integer> COMPARE_FIELD_TOP_TASK_ID =
            new ComparableField<>(TRANSFER_TASKS_CHILD.TASK_ID);
    /** Filter on the UUID of the transfer worker the child task is assigned to (null if unassigned). */
    public static final ComparableField<TransferTasksChildRecord, UUID> COMPARE_FIELD_ASSIGNED_TO =
            new ComparableField<>(TRANSFER_TASKS_CHILD.ASSIGNED_TO);

    /** Creates a query that matches every child task until a condition is set. */
    public ChildTaskQuery() {
        super(TRANSFER_TASKS_CHILD);
    }
}
