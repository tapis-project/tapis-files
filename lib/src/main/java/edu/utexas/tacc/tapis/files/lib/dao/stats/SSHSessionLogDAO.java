package edu.utexas.tacc.tapis.files.lib.dao.stats;

import edu.utexas.tacc.tapis.files.gen.jooq.tables.records.SshSessionLogRecord;
import edu.utexas.tacc.tapis.files.lib.dao.transfers.DAOTransactionContext;
import edu.utexas.tacc.tapis.files.lib.models.managementStats.ConnectionDetails;
import edu.utexas.tacc.tapis.shared.ssh.stats.SessionPoolDetails;
import edu.utexas.tacc.tapis.shared.utils.TapisGsonUtils;
import org.jooq.CommonTableExpression;
import org.jooq.DSLContext;
import org.jooq.Field;
import org.jooq.JSONB;
import org.jooq.Record;
import org.jooq.impl.DSL;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;

import static edu.utexas.tacc.tapis.files.gen.jooq.tables.SshSessionLog.SSH_SESSION_LOG;
import static org.jooq.impl.DSL.name;
import static org.jooq.impl.DSL.select;
import static org.jooq.impl.DSL.rowNumber;
import static org.jooq.impl.DSL.partitionBy;

/**
 * Data access for the {@code ssh_session_log} table. Each row is a snapshot of an SSH session
 * pool's statistics, stored as JSON and labeled with the name of the context (the process,
 * such as "Files API" or "Transfer Worker &lt;uuid&gt;") that recorded it. {@code SshLogger} writes
 * the snapshots periodically, and
 * {@code FilesStatusService} reads the latest one for each context.
 */
public class SSHSessionLogDAO {
    private static final Logger log = LoggerFactory.getLogger(SSHSessionLogDAO.class);

    /**
     * Saves a snapshot of SSH session pool statistics.
     *
     * @param context the transaction to write in
     * @param details the context name and session pool statistics to save
     * @return the inserted row, including its database-assigned {@code created} time
     */
    public SshSessionLogRecord saveSshStats(DAOTransactionContext context, ConnectionDetails details) {
        DSLContext db = DSL.using(context.getConnection());
        return db.insertInto(SSH_SESSION_LOG)
                .set(SSH_SESSION_LOG.SESSION_STATS, JSONB.jsonbOrNull(TapisGsonUtils.getGson().toJson(details.getSessionPoolDetails())))
                .set(SSH_SESSION_LOG.CONTEXT_NAME, details.getContextName())
                .returning()
                .fetchOne();
    }

    /**
     * Returns the most recent SSH statistics snapshot for each context, ordered by context name.
     *
     * @param context the transaction to read in
     * @return one {@link ConnectionDetails} per context
     */
    public List<ConnectionDetails> getSshStats(DAOTransactionContext context) {
        DSLContext db = DSL.using(context.getConnection());

        Field<Integer> rowNumberField = rowNumber()
                .over(
                        partitionBy(SSH_SESSION_LOG.CONTEXT_NAME)
                                .orderBy(SSH_SESSION_LOG.CREATED.desc())
                )
                .as("row_number");

        CommonTableExpression<Record> sessions = name("sessions").as(
                select(SSH_SESSION_LOG.asterisk(), rowNumberField)
                        .from(SSH_SESSION_LOG)
        );

        // ORDER BY must be on the outer query - ordering inside a CTE is not carried through.
        return db.with(sessions)
                .selectFrom(sessions)
                .where(sessions.field("row_number", Integer.class).eq(1))
                .orderBy(sessions.field(SSH_SESSION_LOG.CONTEXT_NAME).asc())
                .fetch().stream().map(record -> {
                    SshSessionLogRecord logRecord = SSH_SESSION_LOG.from(record);
                    ConnectionDetails connectionDetails = new ConnectionDetails();
                    connectionDetails.setContextName(logRecord.getContextName());
                    // session_stats is nullable (saveSshStats stores NULL if the pool details were null)
                    JSONB sessionStats = logRecord.getSessionStats();
                    SessionPoolDetails details = (sessionStats == null) ? null
                            : TapisGsonUtils.getGson().fromJson(sessionStats.data(), SessionPoolDetails.class);
                    connectionDetails.setSessionPoolDetails(details);
                    connectionDetails.setCreated(instantOfLocalDateTime(logRecord.getCreated()));
                    return connectionDetails;
                }).toList();
    }

    /**
     * Deletes snapshots created before the given time, for all contexts. Deleting across all
     * contexts is intentional: it also removes snapshots left by processes that have stopped.
     *
     * @param context the transaction to delete in
     * @param time snapshots created before this time are deleted
     * @return the number of rows deleted
     */
    public int deleteOlderThan(DAOTransactionContext context, Instant time) {
        DSLContext db = DSL.using(context.getConnection());
        return db.delete(SSH_SESSION_LOG)
                .where(SSH_SESSION_LOG.CREATED.lessThan(LocalDateTime.ofInstant(time, ZoneOffset.UTC)))
                .execute();
    }
    private Instant instantOfLocalDateTime(LocalDateTime ldt) {
        if(ldt == null) {
            return null;
        }

        return ldt.toInstant(ZoneOffset.UTC);
    }


}

