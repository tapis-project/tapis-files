package edu.utexas.tacc.tapis.files.lib.models.managementStats;

import org.apache.commons.lang3.StringUtils;

import java.time.Instant;
import java.util.UUID;

/**
 * Fields common to the top, parent and child task summaries returned by the admin status endpoints.
 */
public abstract class TaskInfo {

    private int id;
    private UUID uuid;
    private String status;
    private String tenant;
    private String user;
    private String errorMessage;
    private Instant created;

    TaskInfo(int id, UUID uuid, String status, String tenant, String user, Instant created) {
        this.id = id;
        this.uuid = uuid;
        this.status = status;
        this.tenant = tenant;
        this.user = user;
        this.created = created;
    }

    public int getId() {
        return id;
    }

    public UUID getUuid() {
        return uuid;
    }

    public void setUuid(UUID uuid) {
        this.uuid = uuid;
    }

    public String getStatus() {
        return status;
    }

    public String getTenant() {
        return tenant;
    }

    public String getUser() {
        return user;
    }

    public void setErrorMessage(String errorMessage) {
        this.errorMessage = StringUtils.isBlank(errorMessage) ? null : errorMessage;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    public Instant getCreated() {
        return created;
    }
}
