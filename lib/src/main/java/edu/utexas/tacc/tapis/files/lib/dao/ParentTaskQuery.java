package edu.utexas.tacc.tapis.files.lib.dao;

import edu.utexas.tacc.tapis.files.gen.jooq.tables.records.TransferTasksParentRecord;

import java.time.OffsetDateTime;
import java.util.UUID;

import static edu.utexas.tacc.tapis.files.gen.jooq.tables.TransferTasksParent.TRANSFER_TASKS_PARENT;

/**
 * Query against the {@code transfer_tasks_parent} table, which holds parent tasks (one per
 * element of a transfer request). Run it with {@link FilesDAOHelper}.
 */
public class ParentTaskQuery extends QueryBuilder<TransferTasksParentRecord> {
    /** Sort by the parent task id. */
    public static SortableField<TransferTasksParentRecord, Integer> SORT_FIELD_ID =
            new SortableField<TransferTasksParentRecord, Integer>(TRANSFER_TASKS_PARENT.ID);
    /** Sort by the time the parent task was created. */
    public static SortableField<TransferTasksParentRecord, OffsetDateTime> SORT_FIELD_CREATED =
            new SortableField<TransferTasksParentRecord, OffsetDateTime>(TRANSFER_TASKS_PARENT.CREATED);

    /** Filter on the parent task id. */
    public static final ComparableField<TransferTasksParentRecord, Integer> COMPARE_FIELD_ID =
            new ComparableField<>(TRANSFER_TASKS_PARENT.ID);
    /** Filter on the id of the top task this parent task belongs to. */
    public static final ComparableField<TransferTasksParentRecord, Integer> COMPARE_FIELD_TOP_TASK_ID =
            new ComparableField<>(TRANSFER_TASKS_PARENT.TASK_ID);
    /** Filter on the parent task status (a {@code TransferTaskStatus} name). */
    public static final ComparableField<TransferTasksParentRecord, String> COMPARE_FIELD_STATUS =
            new ComparableField<>(TRANSFER_TASKS_PARENT.STATUS);
    /** Filter on the UUID of the transfer worker the parent task is assigned to (null if unassigned). */
    public static final ComparableField<TransferTasksParentRecord, UUID> COMPARE_FIELD_ASSIGNED_TO =
            new ComparableField<>(TRANSFER_TASKS_PARENT.ASSIGNED_TO);

    /** Creates a query that matches every parent task until a condition is set. */
    public ParentTaskQuery() {
        super(TRANSFER_TASKS_PARENT);
    }
}
