package edu.utexas.tacc.tapis.files.lib.dao;

import edu.utexas.tacc.tapis.files.lib.dao.transfers.DAOTransactionContext;
import edu.utexas.tacc.tapis.files.lib.exceptions.DAOException;
import org.jooq.DSLContext;
import org.jooq.Record;
import org.jooq.impl.DSL;

import java.util.List;

/**
 * Runs {@link QueryBuilder} queries within an existing {@link DAOTransactionContext}. The DAOs
 * use it to fetch rows, a single row, or a row count for a query.
 */
public class FilesDAOHelper {
    /**
     * Returns the rows that match the query, using its condition, sort fields, offset and limit.
     *
     * @param context the transaction to run the query in
     * @param query the query to run
     * @param <R> the jOOQ record type of the table being queried
     * @return the matching rows (empty if none match)
     * @throws DAOException if the query cannot be built
     */
    public <R extends Record> List<R> fetch(DAOTransactionContext context, QueryBuilder<R> query) throws DAOException {
        DSLContext db = DSL.using(context.getConnection());
        var select = db.selectFrom(query.getTable())
                .where(query.getCondition())
                .orderBy(query.buildSortFields());
        if (query.getOffset() != null) {
            select.offset(query.getOffset());
        }
        if (query.getLimit() != null) {
            select.limit(query.getLimit());
        }
        return select.fetch();
    }

    /**
     * Returns the single row that matches the query, using its condition, sort fields, offset
     * and limit.
     *
     * @param context the transaction to run the query in
     * @param query the query to run
     * @param <R> the jOOQ record type of the table being queried
     * @return the matching row, or {@code null} if no row matches
     * @throws DAOException if the query cannot be built
     * @throws org.jooq.exception.TooManyRowsException if more than one row matches
     */
    public <R extends Record> R fetchOne(DAOTransactionContext context, QueryBuilder<R> query) throws DAOException {
        DSLContext db = DSL.using(context.getConnection());
        var select = db.selectFrom(query.getTable())
                .where(query.getCondition())
                .orderBy(query.buildSortFields());
        if (query.getOffset() != null) {
            select.offset(query.getOffset());
        }
        if (query.getLimit() != null) {
            select.limit(query.getLimit());
        }
        return select.fetchOne();
    }

    /**
     * Returns the number of rows that match the query's condition. Sort fields, offset and limit
     * are ignored.
     *
     * @param context the transaction to run the query in
     * @param query the query whose condition is counted
     * @param <R> the jOOQ record type of the table being queried
     * @return the number of matching rows
     * @throws DAOException if the count cannot be read
     */
    public <R extends Record> int fetchCount(DAOTransactionContext context, QueryBuilder<R> query) throws DAOException {
        DSLContext db = DSL.using(context.getConnection());
        return db.fetchCount(query.getTable(), query.getCondition());
    }
}
