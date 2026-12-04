package edu.utexas.tacc.tapis.files.lib.dao;

import edu.utexas.tacc.tapis.files.lib.exceptions.DAOException;
import org.jooq.Condition;
import org.jooq.Record;
import org.jooq.SortField;
import org.jooq.Table;
import org.jooq.TableField;
import org.jooq.impl.DSL;

import java.util.ArrayList;
import java.util.List;

/**
 * Base class for simple, type-safe queries against a single table. A query holds a filter
 * condition, sort fields, and an optional limit and offset, and is run by {@link FilesDAOHelper}.
 * <p>
 * Subclasses (such as {@link TopTaskQuery}, {@link ParentTaskQuery} and {@link ChildTaskQuery})
 * bind the query to a table and publish the fields that callers may filter and sort on, as
 * {@link ComparableField} and {@link SortableField} constants. Callers cannot use arbitrary columns.
 *
 * @param <R> the jOOQ record type of the table being queried
 */
public abstract class QueryBuilder<R extends Record> {
    /** Sort direction for a sort field. {@code DEFAULT} uses the database's default ordering. */
    public enum SortOrder {
        ASC,
        DESC,
        DEFAULT
    }

    /**
     * Wraps a jOOQ table field so that it can be exposed to callers without exposing jOOQ directly.
     *
     * @param <R> the jOOQ record type of the table the field belongs to
     * @param <T> the Java type of the field's value
     */
    protected static class MappedField<R extends Record, T> {
        TableField<R, T> jooqField;

        public MappedField(TableField<R, T> jooqField) {
            this.jooqField = jooqField;
        }

        public TableField<R, T> getJooqField() {
            return jooqField;
        }
    };

    /**
     * A field that may be used to sort query results (see {@link #addSortField}).
     *
     * @param <R> the jOOQ record type of the table the field belongs to
     * @param <T> the Java type of the field's value
     */
    public static class SortableField<R extends Record, T> extends MappedField<R, T>{
        public SortableField(TableField<R, T> jooqField) {
            super(jooqField);
        }
    }

    /**
     * A field that may be used in a filter condition (see {@link QueryCondition}).
     *
     * @param <R> the jOOQ record type of the table the field belongs to
     * @param <T> the Java type of the field's value
     */
    public static class ComparableField<R extends Record, T> extends QueryBuilder.MappedField<R, T> {
        public ComparableField(TableField<R, T> jooqField) {
            super(jooqField);
        }
    }

    private final Table<R> table;
    private List<SortField<?>> sortFields = new ArrayList<>();
    Condition jooqCondition = DSL.noCondition();
    Integer offset;
    Integer limit;

    QueryBuilder(Table<R> table) {
        this.table = table;
    }

    Condition getCondition() {
        return jooqCondition;
    }

    /**
     * Sets the filter condition for this query, replacing any condition set earlier. To combine
     * several conditions, use {@link QueryCondition#and} or {@link QueryCondition#or}. If no
     * condition is set, the query matches every row.
     *
     * @param queryCondition the condition rows must match
     */
    public void setQueryCondition(QueryCondition<R> queryCondition) {
        this.jooqCondition = queryCondition.getCondition();
    }

    /**
     * Adds a sort field. Sort fields are applied in the order they are added.
     *
     * @param field the field to sort on
     * @param sortOrder the sort direction
     * @param <T> the Java type of the field's value
     * @return {@code true} (as specified by {@link java.util.Collection#add})
     */
    public <T> boolean addSortField(SortableField<R, T> field, SortOrder sortOrder) {
        return sortFields.add(field.getJooqField().sort(getJooqSortOrder(sortOrder)));
    }

    protected List<SortField<?>> buildSortFields() throws DAOException {
        return sortFields;
    }

    protected Table<R> getTable() {
        return table;
    }

    /**
     * Sets the maximum number of rows to return.
     *
     * @param limit the maximum number of rows, or {@code null} for no limit
     */
    public void setLimit(Integer limit) {
        this.limit = limit;
    }

    /**
     * @return the maximum number of rows to return, or {@code null} if there is no limit
     */
    public Integer getLimit() {
        return limit;
    }

    /**
     * Sets the number of matching rows to skip before rows are returned.
     *
     * @param offset the number of rows to skip, or {@code null} to skip none
     */
    public void setOffset(Integer offset) {
        this.offset = offset;
    }

    /**
     * @return the number of rows to skip, or {@code null} if none are skipped
     */
    public Integer getOffset() {
        return offset;
    }


    private org.jooq.SortOrder getJooqSortOrder(SortOrder sortOrder) {
        return switch (sortOrder) {
            case ASC -> org.jooq.SortOrder.ASC;
            case DESC -> org.jooq.SortOrder.DESC;
            case DEFAULT -> org.jooq.SortOrder.DEFAULT;
        };
    }
}
