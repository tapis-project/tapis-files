package edu.utexas.tacc.tapis.files.lib.models.managementStats;

import edu.utexas.tacc.tapis.shared.ssh.stats.SessionPoolDetails;

import java.time.Instant;

public class ConnectionDetails {
    private String contextName;
    private SessionPoolDetails sessionPoolDetails;
    private Instant created;

    public String getContextName() {
        return contextName;
    }

    public void setContextName(String contextName) {
        this.contextName = contextName;
    }

    public SessionPoolDetails getSessionPoolDetails() {
        return sessionPoolDetails;
    }

    public void setSessionPoolDetails(SessionPoolDetails sessionPoolDetails) {
        this.sessionPoolDetails = sessionPoolDetails;
    }

    public Instant getCreated() {
        return created;
    }

    public void setCreated(Instant created) {
        this.created = created;
    }
}
