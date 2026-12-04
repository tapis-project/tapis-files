package edu.utexas.tacc.tapis.files.lib.services;

import edu.utexas.tacc.tapis.files.gen.jooq.tables.records.TransferTasksChildRecord;
import edu.utexas.tacc.tapis.files.gen.jooq.tables.records.TransferTasksParentRecord;
import edu.utexas.tacc.tapis.files.gen.jooq.tables.records.TransferTasksRecord;
import edu.utexas.tacc.tapis.files.lib.dao.ChildTaskQuery;
import edu.utexas.tacc.tapis.files.lib.dao.QueryBuilder.SortOrder;
import edu.utexas.tacc.tapis.files.lib.dao.ParentTaskQuery;
import edu.utexas.tacc.tapis.files.lib.dao.QueryCondition;
import edu.utexas.tacc.tapis.files.lib.dao.TopTaskQuery;
import edu.utexas.tacc.tapis.files.lib.dao.stats.SSHSessionLogDAO;
import edu.utexas.tacc.tapis.files.lib.dao.transfers.DAOTransactionContext;
import edu.utexas.tacc.tapis.files.lib.dao.transfers.FileTransfersDAO;
import edu.utexas.tacc.tapis.files.lib.dao.transfers.TransferTaskChildDAO;
import edu.utexas.tacc.tapis.files.lib.dao.transfers.TransferTaskParentDAO;
import edu.utexas.tacc.tapis.files.lib.dao.transfers.TransferWorkerDAO;
import edu.utexas.tacc.tapis.files.lib.exceptions.DAOException;
import edu.utexas.tacc.tapis.files.lib.exceptions.SchedulingPolicyException;
import edu.utexas.tacc.tapis.files.lib.exceptions.ServiceException;
import edu.utexas.tacc.tapis.files.lib.models.TransferTaskChild;
import edu.utexas.tacc.tapis.files.lib.models.TransferTaskParent;
import edu.utexas.tacc.tapis.files.lib.models.managementStats.AssignedChildTaskInfo;
import edu.utexas.tacc.tapis.files.lib.models.managementStats.AssignedParentTaskInfo;
import edu.utexas.tacc.tapis.files.lib.models.managementStats.ChildTaskDetails;
import edu.utexas.tacc.tapis.files.lib.models.managementStats.ChildTaskInfo;
import edu.utexas.tacc.tapis.files.lib.models.managementStats.ConnectionDetails;
import edu.utexas.tacc.tapis.files.lib.models.managementStats.ParentTaskDetails;
import edu.utexas.tacc.tapis.files.lib.models.managementStats.ParentTaskInfo;
import edu.utexas.tacc.tapis.files.lib.models.managementStats.StatusSummary;
import edu.utexas.tacc.tapis.files.lib.models.managementStats.TaskDetails;
import edu.utexas.tacc.tapis.files.lib.models.managementStats.TopTaskDetails;
import edu.utexas.tacc.tapis.files.lib.models.managementStats.TopTaskInfo;
import edu.utexas.tacc.tapis.files.lib.models.managementStats.TransferWorkerInfo;
import edu.utexas.tacc.tapis.files.lib.transfers.DefaultSchedulingPolicy;
import edu.utexas.tacc.tapis.files.lib.transfers.SchedulingPolicy;
import edu.utexas.tacc.tapis.files.lib.utils.LibUtils;
import org.apache.commons.collections.CollectionUtils;
import org.jvnet.hk2.annotations.Service;

import javax.ws.rs.NotFoundException;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import static edu.utexas.tacc.tapis.files.lib.dao.QueryCondition.and;
import static edu.utexas.tacc.tapis.files.lib.dao.QueryCondition.isEqual;
import static edu.utexas.tacc.tapis.files.lib.dao.QueryCondition.isIn;
import static edu.utexas.tacc.tapis.files.lib.dao.QueryCondition.isNotNull;
import static edu.utexas.tacc.tapis.files.lib.dao.QueryCondition.isNull;
import static edu.utexas.tacc.tapis.files.lib.models.TransferTaskStatus.ACCEPTED;
import static edu.utexas.tacc.tapis.files.lib.models.TransferTaskStatus.AWAITING_RETRY;
import static edu.utexas.tacc.tapis.files.lib.models.TransferTaskStatus.COMPLETED;
import static edu.utexas.tacc.tapis.files.lib.models.TransferTaskStatus.FAILED;
import static edu.utexas.tacc.tapis.files.lib.models.TransferTaskStatus.IN_PROGRESS;
import static edu.utexas.tacc.tapis.files.lib.models.TransferTaskStatus.STAGED;

/**
 * Read-only service that reports on the state of the Files transfer system. It backs the
 * site admin status endpoints in {@code FilesStatusResource} ({@code /v3/files/admin/status}).
 * <p>
 * Transfers form a three-level hierarchy:
 * <ul>
 *   <li><b>Top task</b>: one transfer request submitted by a user.</li>
 *   <li><b>Parent task</b>: one element of a top task (a single source/destination pair).</li>
 *   <li><b>Child task</b>: one file transfer produced by expanding a parent task.</li>
 * </ul>
 * Queued and worker-assigned task information comes from the {@link SchedulingPolicy}. Everything
 * else (counts, in progress, awaiting retry, recent results) comes from DAO queries; each endpoint
 * reads its DAO data in a single transaction so the lists are mutually consistent.
 * <p>
 * This class is stateless and is bound as a singleton.
 */
@Service
public class FilesStatusService {
    /** Number of rows the {@link DefaultSchedulingPolicy} caches when it reads tasks. */
    public static final int CACHED_ROWS = 300;

    private final SchedulingPolicy schedulingPolicy = new DefaultSchedulingPolicy(CACHED_ROWS);
    private final FileTransfersDAO topTaskDAO = new FileTransfersDAO();
    private final TransferTaskParentDAO parentTaskDAO = new TransferTaskParentDAO();
    private final TransferTaskChildDAO childTaskDAO = new TransferTaskChildDAO();
    private final TransferWorkerDAO transferWorkerDAO = new TransferWorkerDAO();
    private final SSHSessionLogDAO sshSessionLogDAO = new SSHSessionLogDAO();

    private static final List<String> PARENT_IN_PROGRESS_STATUSES = List.of(STAGED.name(), IN_PROGRESS.name());

    /**
     * Returns task counts for each level of the transfer hierarchy, all read in a single transaction.
     * <ul>
     *   <li>Top tasks: queued (ACCEPTED) and in progress (IN_PROGRESS).</li>
     *   <li>Parent tasks: in progress (STAGED or IN_PROGRESS), assigned to a worker, unassigned
     *       (ACCEPTED and not assigned to a worker), and awaiting retry.</li>
     *   <li>Child tasks: in progress (IN_PROGRESS), assigned to a worker, unassigned (ACCEPTED and
     *       not assigned to a worker), and awaiting retry.</li>
     * </ul>
     *
     * @return a summary of the task counts
     * @throws ServiceException if the counts cannot be read
     */
    // TODO:  rename unnassigned to queued_unassigned or something like that.  Make other names match too.
    public StatusSummary getStatusSummary() throws ServiceException {
        try {
            return DAOTransactionContext.doInTransaction(tx -> {
                StatusSummary s = new StatusSummary();

                // top task counts
                s.setQueuedTopTasks(countTop(tx, isEqual(TopTaskQuery.COMPARE_FIELD_STATUS, ACCEPTED.name())));
                s.setInProgressTopTasks(countTop(tx, isEqual(TopTaskQuery.COMPARE_FIELD_STATUS, IN_PROGRESS.name())));

                // parent task counts
                s.setInProgressParentTasks(countParent(tx,
                        isIn(ParentTaskQuery.COMPARE_FIELD_STATUS, PARENT_IN_PROGRESS_STATUSES)));
                s.setAssignedParentTasks(countParent(tx, isNotNull(ParentTaskQuery.COMPARE_FIELD_ASSIGNED_TO)));
                s.setUnassignedParentTasks(countParent(tx, and(
                        isEqual(ParentTaskQuery.COMPARE_FIELD_STATUS, ACCEPTED.name()),
                        isNull(ParentTaskQuery.COMPARE_FIELD_ASSIGNED_TO))));
                s.setAwaitingRetryParentTasks(countParent(tx,
                        isEqual(ParentTaskQuery.COMPARE_FIELD_STATUS, AWAITING_RETRY.name())));

                // child task counts
                s.setInProgressChildTasks(countChild(tx, isEqual(ChildTaskQuery.COMPARE_FIELD_STATUS, IN_PROGRESS.name())));
                s.setAssignedChildTasks(countChild(tx, isNotNull(ChildTaskQuery.COMPARE_FIELD_ASSIGNED_TO)));
                s.setUnassignedChildTasks(countChild(tx, and(
                        isEqual(ChildTaskQuery.COMPARE_FIELD_STATUS, ACCEPTED.name()),
                        isNull(ChildTaskQuery.COMPARE_FIELD_ASSIGNED_TO))));
                s.setAwaitingRetryChildTasks(countChild(tx,
                        isEqual(ChildTaskQuery.COMPARE_FIELD_STATUS, AWAITING_RETRY.name())));
                return s;
            });
        } catch (Exception ex) {
            throw new ServiceException("Error retrieving status summary", ex);
        }
    }

    /**
     * Returns top task lists: tasks in progress (oldest first), the most recently completed tasks,
     * and the most recently failed tasks (newest first).
     *
     * @param limit maximum number of in-progress top tasks to return
     * @param successLimit maximum number of recently completed top tasks to return
     * @param errorLimit maximum number of recently failed top tasks to return
     * @return the top task details
     * @throws ServiceException if the top task details cannot be read
     */
    public TopTaskDetails getTopTaskDetails(int limit, int successLimit, int errorLimit) throws ServiceException {
        try {
            return DAOTransactionContext.doInTransaction(tx -> {
                TopTaskDetails details = new TopTaskDetails();
                details.getTopInProgress().addAll(
                        listTop(tx, isEqual(TopTaskQuery.COMPARE_FIELD_STATUS, IN_PROGRESS.name()), SortOrder.ASC, limit));
                details.getRecentSuccesses().addAll(
                        listTop(tx, isEqual(TopTaskQuery.COMPARE_FIELD_STATUS, COMPLETED.name()), SortOrder.DESC, successLimit));
                details.getRecentErrors().addAll(
                        listTop(tx, isEqual(TopTaskQuery.COMPARE_FIELD_STATUS, FAILED.name()), SortOrder.DESC, errorLimit));
                return details;
            });
        } catch (Exception ex) {
            throw new ServiceException("Error retrieving top task details", ex);
        }
    }

    /**
     * Returns parent task lists: tasks queued for scheduling, tasks awaiting retry, tasks assigned
     * to transfer workers (with their scheduling priority), and tasks in progress (STAGED or
     * IN_PROGRESS). Database lists are ordered oldest first.
     *
     * @param limitPerType maximum number of tasks in each list
     * @return the parent task details
     * @throws ServiceException if the parent task details cannot be read
     */
    public ParentTaskDetails getParentTaskDetails(int limitPerType) throws ServiceException {
        try {
            // The scheduling policy manages its own transactions.
            List<Integer> queuedParentTaskIds = schedulingPolicy.getQueuedParentTaskIds();

            ParentTaskDetails details = new ParentTaskDetails();
            Set<TransferWorkerInfo> transferWorkers = DAOTransactionContext.doInTransaction(tx -> {
                if (CollectionUtils.isNotEmpty(queuedParentTaskIds)) {
                    details.getQueuedParentTasks().addAll(
                            listParent(tx, isIn(ParentTaskQuery.COMPARE_FIELD_ID, queuedParentTaskIds), limitPerType));
                }
                details.getParentTasksAwaitingRetry().addAll(
                        listParent(tx, isEqual(ParentTaskQuery.COMPARE_FIELD_STATUS, AWAITING_RETRY.name()), limitPerType));
                details.getParentInProgress().addAll(
                        listParent(tx, isIn(ParentTaskQuery.COMPARE_FIELD_STATUS, PARENT_IN_PROGRESS_STATUSES), limitPerType));
                return getTransferWorkers(tx);
            });

            details.getAssignedParentTasks().addAll(getAssignedParentTasks(transferWorkers, limitPerType));
            return details;
        } catch (Exception ex) {
            throw new ServiceException("Error retrieving parent task details", ex);
        }
    }

    /**
     * Returns child task lists: tasks queued for scheduling, tasks awaiting retry, tasks assigned
     * to transfer workers (with their scheduling priority), and tasks in progress. Database lists
     * are ordered oldest first.
     *
     * @param limitPerType maximum number of tasks in each list
     * @return the child task details
     * @throws ServiceException if the child task details cannot be read
     */
    public ChildTaskDetails getChildTaskDetails(int limitPerType) throws ServiceException {
        try {
            // The scheduling policy manages its own transactions.
            List<Integer> queuedChildTaskIds = schedulingPolicy.getQueuedChildTaskIds();

            ChildTaskDetails details = new ChildTaskDetails();
            Set<TransferWorkerInfo> transferWorkers = DAOTransactionContext.doInTransaction(tx -> {
                if (CollectionUtils.isNotEmpty(queuedChildTaskIds)) {
                    details.getQueuedChildTasks().addAll(
                            listChild(tx, isIn(ChildTaskQuery.COMPARE_FIELD_ID, queuedChildTaskIds), limitPerType));
                }
                details.getChildTasksAwaitingRetry().addAll(
                        listChild(tx, isEqual(ChildTaskQuery.COMPARE_FIELD_STATUS, AWAITING_RETRY.name()), limitPerType));
                details.getChildInProgress().addAll(
                        listChild(tx, isEqual(ChildTaskQuery.COMPARE_FIELD_STATUS, IN_PROGRESS.name()), limitPerType));
                return getTransferWorkers(tx);
            });

            details.getAssignedChildTasks().addAll(getAssignedChildTasks(transferWorkers, limitPerType));
            return details;
        } catch (Exception ex) {
            throw new ServiceException("Error retrieving child task details", ex);
        }
    }

    /**
     * Returns a top task, looked up by its numeric id, along with its parent and child tasks
     * (oldest first).
     *
     * @param taskId id of the top task
     * @param parentLimit maximum number of parent tasks to return
     * @param childLimit maximum number of child tasks to return
     * @return the top task with its parent and child tasks
     * @throws ServiceException if the task details cannot be read
     * @throws NotFoundException if no top task has this id
     */
    public TaskDetails getTaskDetailsByTaskId(int taskId, int parentLimit, int childLimit) throws ServiceException {
        return getTaskDetails(isEqual(TopTaskQuery.COMPARE_FIELD_ID, taskId),
                String.valueOf(taskId), parentLimit, childLimit);
    }

    /**
     * Returns a top task, looked up by its UUID, along with its parent and child tasks
     * (oldest first).
     *
     * @param uuid UUID of the top task (must not be null)
     * @param parentLimit maximum number of parent tasks to return
     * @param childLimit maximum number of child tasks to return
     * @return the top task with its parent and child tasks
     * @throws ServiceException if {@code uuid} is null or the task details cannot be read
     * @throws NotFoundException if no top task has this UUID
     */
    public TaskDetails getTaskDetailsByUuid(UUID uuid, int parentLimit, int childLimit) throws ServiceException {
        if (uuid == null) {
            throw new ServiceException("Error: no uuid was provided");
        }
        return getTaskDetails(isEqual(TopTaskQuery.COMPARE_FIELD_UUID, uuid),
                uuid.toString(), parentLimit, childLimit);
    }

    /**
     * Returns SSH connection and session statistics, as logged by {@link SSHSessionLogDAO}.
     *
     * @return SSH connection details
     * @throws ServiceException if the connection information cannot be read
     */
    public List<ConnectionDetails> getConnectionInfo() throws ServiceException {
        try {
            return DAOTransactionContext.doInTransaction(sshSessionLogDAO::getSshStats);
        } catch (Exception ex) {
            throw new ServiceException("Error getting connection information", ex);
        }
    }

    /* ******************* Task details ****************** */

    /**
     * Looks up a single top task and loads its parent and child tasks (oldest first), all in one
     * transaction.
     *
     * @param topTaskCondition condition identifying exactly one top task (by id or UUID)
     * @param idOrUuid the id or UUID being looked up, used only in messages
     * @param parentLimit maximum number of parent tasks to return
     * @param childLimit maximum number of child tasks to return
     * @return the top task with its parent and child tasks
     * @throws ServiceException if the task details cannot be read
     * @throws NotFoundException if no top task matches
     */
    private TaskDetails getTaskDetails(QueryCondition<TransferTasksRecord> topTaskCondition, String idOrUuid,
                                       int parentLimit, int childLimit) throws ServiceException {
        TaskDetails taskDetails;
        try {
            taskDetails = DAOTransactionContext.doInTransaction(tx -> {
                TopTaskQuery topTaskQuery = new TopTaskQuery();
                topTaskQuery.setQueryCondition(topTaskCondition);
                TopTaskInfo topTaskInfo = topTaskDAO.getTopTaskInfo(tx, topTaskQuery);
                if (topTaskInfo == null) {
                    // Not found - skip the parent/child queries; reported as 404 below.
                    return null;
                }

                TaskDetails details = new TaskDetails();
                details.setTopTaskInfo(topTaskInfo);
                details.getParentTaskInfos().addAll(
                        listParent(tx, isEqual(ParentTaskQuery.COMPARE_FIELD_TOP_TASK_ID, topTaskInfo.getId()), parentLimit));
                details.getChildTaskInfos().addAll(
                        listChild(tx, isEqual(ChildTaskQuery.COMPARE_FIELD_TOP_TASK_ID, topTaskInfo.getId()), childLimit));
                return details;
            });
        } catch (Exception ex) {
            throw new ServiceException("Error getting task details for id or uuid: " + idOrUuid, ex);
        }

        // Thrown outside the try so the catch-all above does not turn it into a 500.
        if (taskDetails == null) {
            throw new NotFoundException(LibUtils.getMsg("FILES_STATUS_TASK_NOT_FOUND", idOrUuid));
        }
        return taskDetails;
    }

    /* ******************* Query helpers ****************** */

    private int countTop(DAOTransactionContext tx, QueryCondition<TransferTasksRecord> condition) throws DAOException {
        TopTaskQuery query = new TopTaskQuery();
        query.setQueryCondition(condition);
        return topTaskDAO.countTopTasks(tx, query);
    }

    private int countParent(DAOTransactionContext tx, QueryCondition<TransferTasksParentRecord> condition) throws DAOException {
        ParentTaskQuery query = new ParentTaskQuery();
        query.setQueryCondition(condition);
        return parentTaskDAO.countParentTasks(tx, query);
    }

    private int countChild(DAOTransactionContext tx, QueryCondition<TransferTasksChildRecord> condition) throws DAOException {
        ChildTaskQuery query = new ChildTaskQuery();
        query.setQueryCondition(condition);
        return childTaskDAO.countChildTasks(tx, query);
    }

    /** Top tasks matching the condition, sorted by creation time. */
    private List<TopTaskInfo> listTop(DAOTransactionContext tx, QueryCondition<TransferTasksRecord> condition,
                                      SortOrder createdOrder, int limit) throws DAOException {
        TopTaskQuery query = new TopTaskQuery();
        query.setQueryCondition(condition);
        query.addSortField(TopTaskQuery.SORT_FIELD_CREATED, createdOrder);
        query.setLimit(limit);
        return topTaskDAO.getTopTaskInfos(tx, query);
    }

    /** Parent tasks matching the condition, oldest first. */
    private List<ParentTaskInfo> listParent(DAOTransactionContext tx, QueryCondition<TransferTasksParentRecord> condition,
                                            int limit) throws DAOException {
        ParentTaskQuery query = new ParentTaskQuery();
        query.setQueryCondition(condition);
        query.addSortField(ParentTaskQuery.SORT_FIELD_CREATED, SortOrder.ASC);
        query.setLimit(limit);
        return parentTaskDAO.getParentTaskInfos(tx, query);
    }

    /** Child tasks matching the condition, oldest first. */
    private List<ChildTaskInfo> listChild(DAOTransactionContext tx, QueryCondition<TransferTasksChildRecord> condition,
                                          int limit) throws DAOException {
        ChildTaskQuery query = new ChildTaskQuery();
        query.setQueryCondition(condition);
        query.addSortField(ChildTaskQuery.SORT_FIELD_CREATED, SortOrder.ASC);
        query.setLimit(limit);
        return childTaskDAO.getChildTaskInfos(tx, query);
    }

    /* ******************* Transfer workers & assignments ****************** */

    private Set<TransferWorkerInfo> getTransferWorkers(DAOTransactionContext tx) throws DAOException {
        return transferWorkerDAO.getTransferWorkers(tx).stream().map(transferWorker -> {
            TransferWorkerInfo twInfo = new TransferWorkerInfo();
            twInfo.setUuid(transferWorker.getUuid());
            twInfo.setLastUpdated(transferWorker.getLastUpdated());
            return twInfo;
        }).collect(Collectors.toSet());
    }

    // Note: limit applies to the combined list across all workers, not to each worker.
    private List<AssignedParentTaskInfo> getAssignedParentTasks(Set<TransferWorkerInfo> transferWorkers, int limit) {
        return transferWorkers.stream().flatMap(transferWorker -> {
            try {
                return getAssignedParentTasksForWorker(transferWorker).stream();
            } catch (SchedulingPolicyException e) {
                throw new RuntimeException(e);
            }
        }).limit(limit).toList();
    }

    private List<AssignedParentTaskInfo> getAssignedParentTasksForWorker(TransferWorkerInfo transferWorker) throws SchedulingPolicyException {
        return schedulingPolicy.getParentTasksForWorker(transferWorker.getUuid()).stream()
                .map(prioritized -> {
                    TransferTaskParent task = prioritized.getObject();
                    return AssignedParentTaskInfo.fromParentTask(prioritized.getPriority(), task);
                }).toList();
    }

    // Note: limit applies to the combined list across all workers, not to each worker.
    private List<AssignedChildTaskInfo> getAssignedChildTasks(Set<TransferWorkerInfo> transferWorkers, int limit) {
        return transferWorkers.stream().flatMap(transferWorker -> {
            try {
                return getAssignedChildTasksForWorker(transferWorker).stream();
            } catch (SchedulingPolicyException e) {
                throw new RuntimeException(e);
            }
        }).limit(limit).toList();
    }

    private List<AssignedChildTaskInfo> getAssignedChildTasksForWorker(TransferWorkerInfo transferWorker) throws SchedulingPolicyException {
        return schedulingPolicy.getChildTasksForWorker(transferWorker.getUuid()).stream()
                .map(prioritized -> {
                    TransferTaskChild task = prioritized.getObject();
                    return AssignedChildTaskInfo.fromChildTask(prioritized.getPriority(), task);
                }).toList();
    }
}
