package edu.utexas.tacc.tapis.files.lib.models.managementStats;

import java.time.Instant;
import java.util.UUID;

public class ChildTaskInfo extends TaskInfo {
    private int parentTaskId;
    private int topTaskId;
    private UUID assignedTo;
    private int retriesRemaining;
    private Instant nextRetry;

    public ChildTaskInfo(int id, UUID uuid, String status, int topTaskId, int parentTaskId, String tenant, String user,
                         int retriesRemaining, Instant nextRetry, Instant created) {
        super(id, uuid, status, tenant, user, created);
        this.topTaskId = topTaskId;
        this.parentTaskId = parentTaskId;
        this.retriesRemaining = retriesRemaining;
        this.nextRetry = nextRetry;
    }

    public int getTopTaskId() {
        return topTaskId;
    }

    public int getParentTaskId() {
        return parentTaskId;
    }

    public int getRetriesRemaining() {
        return retriesRemaining;
    }

    public Instant getNextRetry() {
        return nextRetry;
    }

    public UUID getAssignedTo() {
        return assignedTo;
    }

    public void setAssignedTo(UUID assignedTo) {
        this.assignedTo = assignedTo;
    }
}
