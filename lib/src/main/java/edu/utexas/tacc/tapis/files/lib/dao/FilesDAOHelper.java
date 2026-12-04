package edu.utexas.tacc.tapis.files.lib.dao;

import edu.utexas.tacc.tapis.files.lib.dao.transfers.DAOTransactionContext;
import edu.utexas.tacc.tapis.files.lib.exceptions.DAOException;
import edu.utexas.tacc.tapis.files.lib.utils.LibUtils;
import org.jooq.DSLContext;
import org.jooq.Record;
import org.jooq.SelectQuery;
import org.jooq.exception.DataAccessException;
import org.jooq.impl.DSL;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;

/**
 * Runs {@link QueryBuilder} queries within an existing {@link DAOTransactionContext}. The DAOs
 * use it to fetch rows, a single row, or a row count for a query. Database errors are reported
 * as {@link DAOException}. This class is stateless; all methods are static.
 */
public final class FilesDAOHelper {
    private FilesDAOHelper() {}

    /**
     * Null-safe conversion of a jOOQ timestamp column value to an {@link Instant}.
     *
     * @param offsetDateTime the column value (may be null)
     * @return the equivalent Instant, or {@code null} if the value was null
     */
    public static Instant toInstant(OffsetDateTime offsetDateTime) {
        return offsetDateTime == null ? null : offsetDateTime.toInstant();
    }

    /**
     * Returns the rows that match the query, using its condition, sort fields, offset and limit.
     *
     * @param context the transaction to run the query in
     * @param query the query to run
     * @param <R> the jOOQ record type of the table being queried
     * @return the matching rows (empty if none match)
     * @throws DAOException if the query fails
     */
    public static <R extends Record> List<R> fetch(DAOTransactionContext context, QueryBuilder<R> query) throws DAOException {
        try {
            return buildSelect(DSL.using(context.getConnection()), query).fetch();
        } catch (DataAccessException ex) {
            throw queryError(query, ex);
        }
    }

    /**
     * Returns the single row that matches the query, using its condition, sort fields, offset
     * and limit.
     *
     * @param context the transaction to run the query in
     * @param query the query to run
     * @param <R> the jOOQ record type of the table being queried
     * @return the matching row, or {@code null} if no row matches
     * @throws DAOException if the query fails, including when more than one row matches
     */
    public static <R extends Record> R fetchOne(DAOTransactionContext context, QueryBuilder<R> query) throws DAOException {
        try {
            return buildSelect(DSL.using(context.getConnection()), query).fetchOne();
        } catch (DataAccessException ex) {
            throw queryError(query, ex);
        }
    }

    /**
     * Returns the number of rows that match the query's condition. Sort fields, offset and limit
     * are ignored.
     *
     * @param context the transaction to run the query in
     * @param query the query whose condition is counted
     * @param <R> the jOOQ record type of the table being queried
     * @return the number of matching rows
     * @throws DAOException if the count fails
     */
    public static <R extends Record> int fetchCount(DAOTransactionContext context, QueryBuilder<R> query) throws DAOException {
        try {
            DSLContext db = DSL.using(context.getConnection());
            return db.fetchCount(query.getTable(), query.getCondition());
        } catch (DataAccessException ex) {
            throw queryError(query, ex);
        }
    }

    private static <R extends Record> SelectQuery<R> buildSelect(DSLContext db, QueryBuilder<R> query) {
        SelectQuery<R> select = db.selectQuery(query.getTable());
        select.addConditions(query.getCondition());
        select.addOrderBy(query.buildSortFields());
        if (query.getOffset() != null) {
            select.addOffset(query.getOffset());
        }
        if (query.getLimit() != null) {
            select.addLimit(query.getLimit());
        }
        return select;
    }

    private static DAOException queryError(QueryBuilder<?> query, DataAccessException ex) {
        return new DAOException(LibUtils.getMsg("FILES_DAO_QUERY_ERR", query.getTable().getName(), ex.getMessage()), ex);
    }
}
