package edu.utexas.tacc.tapis.files.lib.utils;

import edu.utexas.tacc.tapis.files.lib.config.RuntimeSettings;
import edu.utexas.tacc.tapis.files.lib.dao.stats.SSHSessionLogDAO;
import edu.utexas.tacc.tapis.files.lib.dao.transfers.DAOTransactionContext;
import edu.utexas.tacc.tapis.files.lib.models.managementStats.ConnectionDetails;
import edu.utexas.tacc.tapis.shared.ssh.SshSessionPool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class SshLogger {
    private static final Logger log = LoggerFactory.getLogger(SshLogger.class);
    private static final long SSH_LOGGER_SHUTDOWN_TIMEOUT_MILLISECONDS = 5000;
    private final ScheduledExecutorService loggerExecutorService;
    private final String contextName;

    public SshLogger(String contextName) {
        this.contextName = contextName;
        // Named daemon thread: easy to identify in thread dumps, and can never keep the JVM alive on exit
        // (shutdown() is still called explicitly from the shutdown hooks).
        this.loggerExecutorService = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "ssh-stats-logger-" + contextName);
            thread.setDaemon(true);
            return thread;
        });
    }

    public void start() {
        int intervalSeconds = RuntimeSettings.get().getSshStatsLogIntervalSeconds();
        int retentionMinutes = RuntimeSettings.get().getSshStatsRetentionMinutes();
        loggerExecutorService.scheduleAtFixedRate(() -> {
            try {
                SSHSessionLogDAO msDao = new SSHSessionLogDAO();
                DAOTransactionContext.doInTransaction(tx -> {
                    msDao.deleteOlderThan(tx, Instant.now().minus(retentionMinutes, ChronoUnit.MINUTES));
                    ConnectionDetails details = new ConnectionDetails();
                    details.setContextName(contextName);
                    details.setSessionPoolDetails(SshSessionPool.getInstance().getDetailsAsJson(false));
                    return msDao.saveSshStats(tx, details);
                });
            } catch (Throwable th) {
                String msg = LibUtils.getMsg("SSH_LOGGER_ERROR", th.getMessage());
                log.warn(msg, th);
            }
        }, 0, intervalSeconds, TimeUnit.SECONDS);
    }

    public void shutdown() {
        log.info(LibUtils.getMsg("SSH_LOGGER_SHUTDOWN"));
        // shutdown() stops future periodic runs (continueExistingPeriodicTasksAfterShutdown defaults to false).
        // A snapshot that is already being written is allowed to finish; if it doesn't finish within the
        // timeout, shutdownNow() interrupts it.
        loggerExecutorService.shutdown();
        try {
            if (!loggerExecutorService.awaitTermination(SSH_LOGGER_SHUTDOWN_TIMEOUT_MILLISECONDS, TimeUnit.MILLISECONDS)) {
                loggerExecutorService.shutdownNow();
            }
        } catch (InterruptedException ex) {
            log.warn(LibUtils.getMsg("SSH_LOGGER_SHUTDOWN_ERROR", ex.getMessage()), ex);
            loggerExecutorService.shutdownNow();
            Thread.currentThread().interrupt();
        }

        log.info(LibUtils.getMsg("SSH_LOGGER_SHUTDOWN_COMPLETE"));
    }
}
