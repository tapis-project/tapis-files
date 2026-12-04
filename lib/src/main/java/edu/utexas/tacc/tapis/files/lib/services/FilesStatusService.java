package edu.utexas.tacc.tapis.files.lib.services;

import edu.utexas.tacc.tapis.files.lib.dao.ChildTaskQuery;
import edu.utexas.tacc.tapis.files.lib.dao.QueryBuilder;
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
import edu.utexas.tacc.tapis.files.lib.models.TransferTaskStatus;
import edu.utexas.tacc.tapis.files.lib.models.managementStats.AssignedChildTaskInfo;
import edu.utexas.tacc.tapis.files.lib.models.managementStats.AssignedParentTaskInfo;
import edu.utexas.tacc.tapis.files.lib.models.managementStats.ChildTaskDetails;
import edu.utexas.tacc.tapis.files.lib.models.managementStats.ConnectionDetails;
import edu.utexas.tacc.tapis.files.lib.models.managementStats.ParentTaskDetails;
import edu.utexas.tacc.tapis.files.lib.models.managementStats.StatusSummary;
import edu.utexas.tacc.tapis.files.lib.models.managementStats.ChildTaskInfo;
import edu.utexas.tacc.tapis.files.lib.models.managementStats.ParentTaskInfo;
import edu.utexas.tacc.tapis.files.lib.models.managementStats.TaskDetails;
import edu.utexas.tacc.tapis.files.lib.models.managementStats.TopTaskDetails;
import edu.utexas.tacc.tapis.files.lib.models.managementStats.TopTaskInfo;
import edu.utexas.tacc.tapis.files.lib.models.managementStats.TransferWorkerInfo;
import edu.utexas.tacc.tapis.files.lib.transfers.DefaultSchedulingPolicy;
import edu.utexas.tacc.tapis.files.lib.transfers.SchedulingPolicy;
import org.apache.commons.collections.CollectionUtils;
import org.jvnet.hk2.annotations.Service;

import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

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
 * else (counts, in progress, awaiting retry, recent results) comes from DAO queries.
 */
@Service
public class FilesStatusService {
    /** Number of rows the {@link DefaultSchedulingPolicy} caches when it reads tasks. */
    public static final int CACHED_ROWS = 300;
    SchedulingPolicy schedulingPolicy = new DefaultSchedulingPolicy(CACHED_ROWS);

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
            StatusSummary statusSummary = new StatusSummary();
            FileTransfersDAO topTaskDAO = new FileTransfersDAO();
            TransferTaskParentDAO parentTaskDAO = new TransferTaskParentDAO();
            TransferTaskChildDAO childTaskDAO = new TransferTaskChildDAO();
            return DAOTransactionContext.doInTransaction(tx -> {
                // top task counts
                {
                    TopTaskQuery query = new TopTaskQuery();
                    query.setQueryCondition(
                        QueryCondition.isEqual(TopTaskQuery.COMPARE_FIELD_STATUS, TransferTaskStatus.ACCEPTED.name())
                    );
                    statusSummary.setQueuedTopTasks(topTaskDAO.countTopTasks(tx, query));
                }
                {
                    TopTaskQuery query = new TopTaskQuery();
                    query.setQueryCondition(
                        QueryCondition.isEqual(TopTaskQuery.COMPARE_FIELD_STATUS, TransferTaskStatus.IN_PROGRESS.name())
                    );
                    statusSummary.setInProgressTopTasks(topTaskDAO.countTopTasks(tx, query));
                }

                // parent task counts
                {
                    ParentTaskQuery query = new ParentTaskQuery();
                    query.setQueryCondition(
                        QueryCondition.isIn(ParentTaskQuery.COMPARE_FIELD_STATUS,
                                List.of(TransferTaskStatus.STAGED.name(), TransferTaskStatus.IN_PROGRESS.name())
                        )
                    );
                    statusSummary.setInProgressParentTasks(parentTaskDAO.countParentTasks(tx, query));
                }
                {
                    ParentTaskQuery query = new ParentTaskQuery();
                    query.setQueryCondition(
                        QueryCondition.isNotNull(ParentTaskQuery.COMPARE_FIELD_ASSIGNED_TO)
                    );
                    statusSummary.setAssignedParentTasks(parentTaskDAO.countParentTasks(tx, query));
                }
                {
                    ParentTaskQuery query = new ParentTaskQuery();
                    query.setQueryCondition(
                        QueryCondition.and(
                            QueryCondition.isEqual(ParentTaskQuery.COMPARE_FIELD_STATUS, TransferTaskStatus.ACCEPTED.name()),
                            QueryCondition.isNull(ParentTaskQuery.COMPARE_FIELD_ASSIGNED_TO)
                        )
                    );
                    statusSummary.setUnassignedParentTasks(parentTaskDAO.countParentTasks(tx, query));
                }
                {
                    ParentTaskQuery query = new ParentTaskQuery();
                    query.setQueryCondition(
                            QueryCondition.isEqual(ParentTaskQuery.COMPARE_FIELD_STATUS, TransferTaskStatus.AWAITING_RETRY.name())
                    );
                    statusSummary.setAwaitingRetryParentTasks(parentTaskDAO.countParentTasks(tx, query));
                }

                // child task counts
                {
                    ChildTaskQuery query = new ChildTaskQuery();
                    query.setQueryCondition(
                        QueryCondition.isEqual(ChildTaskQuery.COMPARE_FIELD_STATUS, TransferTaskStatus.IN_PROGRESS.name())
                    );
                    statusSummary.setInProgressChildTasks(childTaskDAO.countChildTasks(tx, query));
                }
                {
                    ChildTaskQuery query = new ChildTaskQuery();
                    query.setQueryCondition(
                        QueryCondition.isNotNull(ChildTaskQuery.COMPARE_FIELD_ASSIGNED_TO)
                    );
                    statusSummary.setAssignedChildTasks(childTaskDAO.countChildTasks(tx, query));
                }
                {
                    ChildTaskQuery query = new ChildTaskQuery();
                    query.setQueryCondition(
                        QueryCondition.and(
                            QueryCondition.isEqual(ChildTaskQuery.COMPARE_FIELD_STATUS, TransferTaskStatus.ACCEPTED.name()),
                            QueryCondition.isNull(ChildTaskQuery.COMPARE_FIELD_ASSIGNED_TO)
                        )
                    );
                    statusSummary.setUnassignedChildTasks(childTaskDAO.countChildTasks(tx, query));
                }
                {
                    ChildTaskQuery query = new ChildTaskQuery();
                    query.setQueryCondition(
                        QueryCondition.isEqual(ChildTaskQuery.COMPARE_FIELD_STATUS, TransferTaskStatus.AWAITING_RETRY.name())
                    );
                    statusSummary.setAwaitingRetryChildTasks(childTaskDAO.countChildTasks(tx, query));
                }
                return statusSummary;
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
        TopTaskDetails topTaskDetails = new TopTaskDetails();
        try {
            topTaskDetails.getTopInProgress().addAll(getTopInProgressTasks(limit));
            topTaskDetails.getRecentSuccesses().addAll(getTopTaskRecentSuccesses(successLimit));
            topTaskDetails.getRecentErrors().addAll(getTopTaskRecentErrors(errorLimit));
        } catch (Exception ex) {
            throw new ServiceException("Error retrieving top task details", ex);
        }

        return topTaskDetails;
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
        ParentTaskDetails parentTaskDetails = new ParentTaskDetails();
        try {
            Set<TransferWorkerInfo> transferWorkers = getTransferWorkers();

            List<Integer> queuedParentTaskIds = schedulingPolicy.getQueuedParentTaskIds();
            parentTaskDetails.getQueuedParentTasks().addAll(getQueuedParentTasks(queuedParentTaskIds, limitPerType));
            parentTaskDetails.getParentTasksAwaitingRetry().addAll(getParentTasksWaitingForRetry(limitPerType));
            parentTaskDetails.getAssignedParentTasks().addAll(getAssignedParentTasks(transferWorkers, limitPerType));
            parentTaskDetails.getParentInProgress().addAll(getParentInProgressTasks(limitPerType));

        } catch (Exception ex) {
            throw new ServiceException("Error retrieving parent task details", ex);
        }

        return parentTaskDetails;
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
        ChildTaskDetails childTaskDetails = new ChildTaskDetails();
        try {
            Set<TransferWorkerInfo> transferWorkers = getTransferWorkers();

            List<Integer> queuedChildTaskIds = schedulingPolicy.getQueuedChildTaskIds();
            childTaskDetails.getQueuedChildTasks().addAll(getQueuedChildTasks(queuedChildTaskIds, limitPerType));
            childTaskDetails.getChildTasksAwaitingRetry().addAll(getChildTasksWaitingForRetry(limitPerType));
            childTaskDetails.getAssignedChildTasks().addAll(getAssignedChildTasks(transferWorkers, limitPerType));
            childTaskDetails.getChildInProgress().addAll(getChildInProgressTasks(limitPerType));
        } catch (Exception ex) {
            throw new ServiceException("Error retrieving child task details", ex);
        }

        return childTaskDetails;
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
     */
    public TaskDetails getTaskDetailsByTaskId(int taskId, int parentLimit, int childLimit) throws ServiceException {
        TaskDetails taskDetails = new TaskDetails();
        try {
            FileTransfersDAO topTaskDAO = new FileTransfersDAO();
            TransferTaskChildDAO childTaskDAO = new TransferTaskChildDAO();
            TransferTaskParentDAO parentTaskDAO = new TransferTaskParentDAO();

            return DAOTransactionContext.doInTransaction(tx -> {
                TopTaskQuery topTaskQuery = new TopTaskQuery();
                topTaskQuery.setQueryCondition(
                        QueryCondition.isEqual(TopTaskQuery.COMPARE_FIELD_ID, taskId)
                );
                topTaskQuery.addSortField(TopTaskQuery.SORT_FIELD_CREATED, QueryBuilder.SortOrder.ASC);
                TopTaskInfo topTaskInfo = topTaskDAO.getTopTaskInfo(tx, topTaskQuery);
                taskDetails.setTopTaskInfo(topTaskInfo);

                ParentTaskQuery parentTaskQuery = new ParentTaskQuery();
                parentTaskQuery.setQueryCondition(
                        QueryCondition.isEqual(ParentTaskQuery.COMPARE_FIELD_TOP_TASK_ID, topTaskInfo.getId())
                );
                parentTaskQuery.addSortField(ParentTaskQuery.SORT_FIELD_CREATED, QueryBuilder.SortOrder.ASC);
                parentTaskQuery.setLimit(parentLimit);
                taskDetails.getParentTaskInfos().addAll(parentTaskDAO.getParentTaskInfos(tx, parentTaskQuery));

                ChildTaskQuery childTaskQuery = new ChildTaskQuery();
                childTaskQuery.setQueryCondition(
                        QueryCondition.isEqual(ChildTaskQuery.COMPARE_FIELD_TOP_TASK_ID, topTaskInfo.getId())
                );
                childTaskQuery.addSortField(ChildTaskQuery.SORT_FIELD_CREATED, QueryBuilder.SortOrder.ASC);
                childTaskQuery.setLimit(childLimit);
                taskDetails.getChildTaskInfos().addAll(childTaskDAO.getChildTaskInfos(tx, childTaskQuery));
                return taskDetails;
            });
        } catch (Exception ex) {
            throw new ServiceException("Error getting task details by id for id: " + taskId, ex);
        }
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
     */
    public TaskDetails getTaskDetailsByUuid(UUID uuid, int parentLimit, int childLimit) throws ServiceException {
        TaskDetails taskDetails = new TaskDetails();
        if (uuid == null) {
            throw new ServiceException("Error: no uuid was provided");
        } else {
            try {
                FileTransfersDAO topTaskDAO = new FileTransfersDAO();
                TransferTaskChildDAO childTaskDAO = new TransferTaskChildDAO();
                TransferTaskParentDAO parentTaskDAO = new TransferTaskParentDAO();
                return DAOTransactionContext.doInTransaction(tx -> {
                    TopTaskQuery topTaskQuery = new TopTaskQuery();
                    topTaskQuery.setQueryCondition(
                            QueryCondition.isEqual(TopTaskQuery.COMPARE_FIELD_UUID, uuid)
                    );
                    topTaskQuery.addSortField(TopTaskQuery.SORT_FIELD_CREATED, QueryBuilder.SortOrder.ASC);
                    TopTaskInfo topTaskInfo = topTaskDAO.getTopTaskInfo(tx, topTaskQuery);
                    taskDetails.setTopTaskInfo(topTaskInfo);

                    ParentTaskQuery parentTaskQuery = new ParentTaskQuery();
                    parentTaskQuery.setQueryCondition(
                            QueryCondition.isEqual(ParentTaskQuery.COMPARE_FIELD_TOP_TASK_ID, topTaskInfo.getId())
                    );
                    parentTaskQuery.addSortField(ParentTaskQuery.SORT_FIELD_CREATED, QueryBuilder.SortOrder.ASC);
                    parentTaskQuery.setLimit(parentLimit);
                    taskDetails.getParentTaskInfos().addAll(parentTaskDAO.getParentTaskInfos(tx, parentTaskQuery));

                    ChildTaskQuery childTaskQuery = new ChildTaskQuery();
                    childTaskQuery.setQueryCondition(
                            QueryCondition.isEqual(ChildTaskQuery.COMPARE_FIELD_TOP_TASK_ID, topTaskInfo.getId())
                    );
                    childTaskQuery.addSortField(ChildTaskQuery.SORT_FIELD_CREATED, QueryBuilder.SortOrder.ASC);
                    childTaskQuery.setLimit(childLimit);
                    taskDetails.getChildTaskInfos().addAll(childTaskDAO.getChildTaskInfos(tx, childTaskQuery));
                    return taskDetails;
                });
            } catch (Exception ex) {
                throw new ServiceException("Error getting task details by uuid for uuid: " + uuid, ex);
            }
        }
    }

    /**
     * Returns SSH connection and session statistics, as logged by {@link SSHSessionLogDAO}.
     *
     * @return SSH connection details
     * @throws ServiceException if the connection information cannot be read
     */
    public List<ConnectionDetails> getConnectionInfo() throws ServiceException {
        try {
            SSHSessionLogDAO msDAO = new SSHSessionLogDAO();
            return DAOTransactionContext.doInTransaction(tx -> {
                return msDAO.getSshStats(tx);
            });
        } catch (Exception ex) {
            throw new ServiceException("Error getting connection information", ex);
        }
    }

    /* ******************* Transfer Worker Stuff ****************** */
    private Set<TransferWorkerInfo> getTransferWorkers() throws DAOException {
        TransferWorkerDAO twDao = new TransferWorkerDAO();
        return DAOTransactionContext.doInTransaction(tx -> {
            return twDao.getTransferWorkers(tx);
        }).stream().map(transferWorker -> {
            TransferWorkerInfo twInfo = new TransferWorkerInfo();
            twInfo.setUuid(transferWorker.getUuid().toString());
            twInfo.setLast_updated(transferWorker.getLastUpdated());
            return twInfo;
        }).collect(Collectors.toSet());
    }

    /* ******************* Parent Task Stuff ****************** */
    // Note: limit applies to the combined list across all workers, not to each worker.
    private List<AssignedParentTaskInfo> getAssignedParentTasks(Set<TransferWorkerInfo> transferWorkers, int limit) throws SchedulingPolicyException {
        return transferWorkers.stream().flatMap(transferWorker -> {
            try {
                return getAssignedParentTasksForWorker(transferWorker).stream();
            } catch (SchedulingPolicyException e) {
                throw new RuntimeException(e);
            }
        }).limit(limit).toList();
    }
    private List<AssignedParentTaskInfo> getAssignedParentTasksForWorker(TransferWorkerInfo transferWorker) throws SchedulingPolicyException {
        List<AssignedParentTaskInfo> assignedParentTaskInfos = schedulingPolicy.getParentTasksForWorker(
                UUID.fromString(transferWorker.getUuid())).stream().map(prioritizedParentTask -> {
            TransferTaskParent ttp = prioritizedParentTask.getObject();
            return AssignedParentTaskInfo.fromParentTask(prioritizedParentTask.getPriority(), ttp);
        }).toList();
        return assignedParentTaskInfos;
    }

    private List<ParentTaskInfo> getQueuedParentTasks(List<Integer> queuedParentTaskIds, int limit) throws DAOException {
        TransferTaskParentDAO parentTaskDAO = new TransferTaskParentDAO();
        return DAOTransactionContext.doInTransaction(tx -> {
            ParentTaskQuery query = new ParentTaskQuery();
            if(CollectionUtils.isEmpty(queuedParentTaskIds)) {
                return Collections.emptyList();
            }
            query.setQueryCondition(
                    QueryCondition.isIn(ParentTaskQuery.COMPARE_FIELD_ID, queuedParentTaskIds)
            );
            query.addSortField(ParentTaskQuery.SORT_FIELD_CREATED, QueryBuilder.SortOrder.ASC);
            query.setLimit(limit);
            return parentTaskDAO.getParentTaskInfos(tx, query);
        });
    }

    private List<ParentTaskInfo> getParentTasksWaitingForRetry(int limit) throws DAOException {
        TransferTaskParentDAO parentTaskDAO = new TransferTaskParentDAO();
        return DAOTransactionContext.doInTransaction(tx -> {
            ParentTaskQuery query = new ParentTaskQuery();
            query.setQueryCondition(
                    QueryCondition.isEqual(ParentTaskQuery.COMPARE_FIELD_STATUS, TransferTaskStatus.AWAITING_RETRY.name())
            );
            query.addSortField(ParentTaskQuery.SORT_FIELD_CREATED, QueryBuilder.SortOrder.ASC);
            query.setLimit(limit);
            return parentTaskDAO.getParentTaskInfos(tx, query);
        });
    }
    private List<ParentTaskInfo> getParentInProgressTasks(int limit) throws DAOException {
        TransferTaskParentDAO parentTaskDAO = new TransferTaskParentDAO();
        return DAOTransactionContext.doInTransaction(tx -> {
            ParentTaskQuery query = new ParentTaskQuery();
            query.setQueryCondition(
                    QueryCondition.isIn(ParentTaskQuery.COMPARE_FIELD_STATUS,
                                    List.of(TransferTaskStatus.STAGED.name(), TransferTaskStatus.IN_PROGRESS.name())
                    )
            );
            query.addSortField(ParentTaskQuery.SORT_FIELD_CREATED, QueryBuilder.SortOrder.ASC);
            query.setLimit(limit);
            return parentTaskDAO.getParentTaskInfos(tx, query);
        });
    }

    /* ******************* Child Task Stuff ****************** */
    // Note: limit applies to the combined list across all workers, not to each worker.
    private List<AssignedChildTaskInfo> getAssignedChildTasks(Set<TransferWorkerInfo> transferWorkers, int limit) throws SchedulingPolicyException {
        return transferWorkers.stream().flatMap(transferWorker -> {
            try {
                return getAssignedChildTasksForWorker(transferWorker).stream();
            } catch (SchedulingPolicyException e) {
                throw new RuntimeException(e);
            }
        }).limit(limit).toList();
    }
    private List<AssignedChildTaskInfo> getAssignedChildTasksForWorker(TransferWorkerInfo transferWorker) throws SchedulingPolicyException {
        List<AssignedChildTaskInfo> assignedChildTaskInfos = schedulingPolicy.getChildTasksForWorker(
                UUID.fromString(transferWorker.getUuid())).stream().map(prioritizedChildTask -> {
            TransferTaskChild ttp = prioritizedChildTask.getObject();
            return AssignedChildTaskInfo.fromChildTask(prioritizedChildTask.getPriority(), ttp);
        }).toList();
        return assignedChildTaskInfos;
    }

    private List<ChildTaskInfo> getQueuedChildTasks(List<Integer> queuedChildTaskIds, int limit) throws DAOException {
        TransferTaskChildDAO childTaskDAO = new TransferTaskChildDAO();
        return DAOTransactionContext.doInTransaction(tx -> {
            ChildTaskQuery query = new ChildTaskQuery();

            // if there are no queued child task ids, no need to do a query.
            if(CollectionUtils.isEmpty(queuedChildTaskIds)) {
                return Collections.EMPTY_LIST;
            }
            query.setQueryCondition(
                    QueryCondition.isIn(ChildTaskQuery.COMPARE_FIELD_ID, queuedChildTaskIds)
            );
            query.addSortField(ChildTaskQuery.SORT_FIELD_CREATED, QueryBuilder.SortOrder.ASC);
            query.setLimit(limit);
            return childTaskDAO.getChildTaskInfos(tx, query);
        });
    }

    private List<ChildTaskInfo> getChildTasksWaitingForRetry(int limit) throws DAOException {
        TransferTaskChildDAO childTaskDAO = new TransferTaskChildDAO();
        return DAOTransactionContext.doInTransaction(tx -> {
            ChildTaskQuery query = new ChildTaskQuery();
            query.setQueryCondition(
                    QueryCondition.isEqual(ChildTaskQuery.COMPARE_FIELD_STATUS, TransferTaskStatus.AWAITING_RETRY.name())
            );
            query.addSortField(ChildTaskQuery.SORT_FIELD_CREATED, QueryBuilder.SortOrder.ASC);
            query.setLimit(limit);
            return childTaskDAO.getChildTaskInfos(tx, query);
        });
    }
    private List<ChildTaskInfo> getChildInProgressTasks(int limit) throws DAOException {
        TransferTaskChildDAO childTaskDAO = new TransferTaskChildDAO();
        return DAOTransactionContext.doInTransaction(tx -> {
            ChildTaskQuery query = new ChildTaskQuery();
            query.setQueryCondition(
                    QueryCondition.isEqual(ChildTaskQuery.COMPARE_FIELD_STATUS, TransferTaskStatus.IN_PROGRESS.name())
            );
            query.addSortField(ChildTaskQuery.SORT_FIELD_CREATED, QueryBuilder.SortOrder.ASC);
            query.setLimit(limit);
            return childTaskDAO.getChildTaskInfos(tx, query);
        });
    }

    /* ******************* Top Task Stuff ****************** */
    private List<TopTaskInfo> getTopInProgressTasks(int limit) throws DAOException {
        FileTransfersDAO topTaskDAO = new FileTransfersDAO();
        return DAOTransactionContext.doInTransaction(tx -> {
            TopTaskQuery query = new TopTaskQuery();
            query.setQueryCondition(
                    QueryCondition.isEqual(TopTaskQuery.COMPARE_FIELD_STATUS, TransferTaskStatus.IN_PROGRESS.name())
            );
            query.addSortField(TopTaskQuery.SORT_FIELD_CREATED, QueryBuilder.SortOrder.ASC);
            query.setLimit(limit);
            return topTaskDAO.getTopTaskInfos(tx, query);
        });
    }

    private List<TopTaskInfo> getTopTaskRecentSuccesses(int limit) throws DAOException {
        FileTransfersDAO topTaskDAO = new FileTransfersDAO();
        return DAOTransactionContext.doInTransaction(tx -> {
            TopTaskQuery query = new TopTaskQuery();
            query.setQueryCondition(
                    QueryCondition.isEqual(TopTaskQuery.COMPARE_FIELD_STATUS, TransferTaskStatus.COMPLETED.name())
            );
            query.addSortField(TopTaskQuery.SORT_FIELD_CREATED, QueryBuilder.SortOrder.DESC);
            query.setLimit(limit);
            return topTaskDAO.getTopTaskInfos(tx, query);
        });
    }
    private List<TopTaskInfo> getTopTaskRecentErrors(int limit) throws DAOException {
        FileTransfersDAO topTaskDAO = new FileTransfersDAO();
        return DAOTransactionContext.doInTransaction(tx -> {
            TopTaskQuery query = new TopTaskQuery();
            query.setQueryCondition(
                    QueryCondition.isEqual(TopTaskQuery.COMPARE_FIELD_STATUS, TransferTaskStatus.FAILED.name())
            );
            query.addSortField(TopTaskQuery.SORT_FIELD_CREATED, QueryBuilder.SortOrder.DESC);
            query.setLimit(limit);
            return topTaskDAO.getTopTaskInfos(tx, query);
        });
    }


}
