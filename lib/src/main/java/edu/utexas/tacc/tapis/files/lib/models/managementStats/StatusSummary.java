package edu.utexas.tacc.tapis.files.lib.models.managementStats;

public class StatusSummary {
    private int queuedTopTasks;
    private int inProgressTopTasks;

    private int inProgressChildTasks;
    private int assignedChildTasks;
    private int unassignedChildTasks;
    private int awaitingRetryChildTasks;

    private int inProgressParentTasks;
    private int assignedParentTasks;
    private int unassignedParentTasks;
    private int awaitingRetryParentTasks;


    public int getQueuedTopTasks() {
        return queuedTopTasks;
    }

    public void setQueuedTopTasks(int queuedTopTasks) {
        this.queuedTopTasks = queuedTopTasks;
    }

    public int getInProgressTopTasks() {
        return inProgressTopTasks;
    }

    public void setInProgressTopTasks(int inProgressTopTasks) {
        this.inProgressTopTasks = inProgressTopTasks;
    }


    public int getInProgressChildTasks() {
        return inProgressChildTasks;
    }

    public void setInProgressChildTasks(int inProgressChildTasks) {
        this.inProgressChildTasks = inProgressChildTasks;
    }

    public int getAssignedChildTasks() {
        return assignedChildTasks;
    }

    public void setAssignedChildTasks(int assignedChildTasks) {
        this.assignedChildTasks = assignedChildTasks;
    }

    public int getUnassignedChildTasks() {
        return unassignedChildTasks;
    }

    public void setUnassignedChildTasks(int unassignedChildTasks) {
        this.unassignedChildTasks = unassignedChildTasks;
    }

    public int getAwaitingRetryChildTasks() {
        return awaitingRetryChildTasks;
    }

    public void setAwaitingRetryChildTasks(int awaitingRetryChildTasks) {
        this.awaitingRetryChildTasks = awaitingRetryChildTasks;
    }

    public int getInProgressParentTasks() {
        return inProgressParentTasks;
    }

    public void setInProgressParentTasks(int inProgressParentTasks) {
        this.inProgressParentTasks = inProgressParentTasks;
    }

    public int getAssignedParentTasks() {
        return assignedParentTasks;
    }

    public void setAssignedParentTasks(int assignedParentTasks) {
        this.assignedParentTasks = assignedParentTasks;
    }

    public int getUnassignedParentTasks() {
        return unassignedParentTasks;
    }

    public void setUnassignedParentTasks(int unassignedParentTasks) {
        this.unassignedParentTasks = unassignedParentTasks;
    }

    public int getAwaitingRetryParentTasks() {
        return awaitingRetryParentTasks;
    }

    public void setAwaitingRetryParentTasks(int awaitingRetryParentTasks) {
        this.awaitingRetryParentTasks = awaitingRetryParentTasks;
    }
}
