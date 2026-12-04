package edu.utexas.tacc.tapis.files.lib.models.managementStats;

import java.time.Instant;
import java.util.UUID;

public class ParentTaskInfo extends TaskInfo {
    private int topTaskId;
    private int retriesRemaining;
    private Instant nextRetry;
    private UUID assignedTo;

    public ParentTaskInfo(int id, UUID uuid, String status, int topTaskId, String tenant, String user, int retriesRemaining,
                          Instant nextRetry, Instant created) {
        super(id, uuid, status, tenant, user, created);
        this.topTaskId = topTaskId;
        this.retriesRemaining = retriesRemaining;
        this.nextRetry = nextRetry;
    }

    public int getTopTaskId() {
        return topTaskId;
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
