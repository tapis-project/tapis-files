package edu.utexas.tacc.tapis.files.lib.dao;

import org.jooq.Condition;
import org.jooq.Field;
import org.jooq.Record;
import org.jooq.impl.DSL;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

import static edu.utexas.tacc.tapis.files.lib.dao.QueryBuilder.ComparableField;

/**
 * A filter condition for a {@link QueryBuilder}. Conditions are created with the static factory
 * methods, which compare a {@link ComparableField} with a value, and can be combined with
 * {@link #and} and {@link #or}. For example:
 * <pre>{@code
 * query.setQueryCondition(
 *     QueryCondition.and(
 *         QueryCondition.isEqual(ParentTaskQuery.COMPARE_FIELD_STATUS, "ACCEPTED"),
 *         QueryCondition.isNull(ParentTaskQuery.COMPARE_FIELD_ASSIGNED_TO)));
 * }</pre>
 * This class wraps a jOOQ {@link Condition}, so callers don't depend on jOOQ directly.
 *
 * @param <R> the jOOQ record type of the table the condition applies to
 */
public class QueryCondition<R extends Record> {
    /** The comparisons that can be made between a field and a value. Each maps to a jOOQ comparator. */
    public enum Comparator {
        EQUALS,
        NOT_EQUALS,
        LESS,
        LESS_OR_EQUAL,
        GREATER,
        GREATER_OR_EQUAL,
        IS_DISTINCT_FROM,
        IS_NOT_DISTINCT_FROM,
        LIKE,
        NOT_LIKE,
        SIMILAR_TO,
        NOT_SIMILAR_TO,
        LIKE_IGNORE_CASE,
        NOT_LIKE_IGNORE_CASE,
    }

    /**
     * Creates the condition <code>field = value</code>.
     *
     * @param field the field to compare
     * @param value the value to compare with
     * @return the new condition
     */
    public static <R extends Record, T> QueryCondition<R> isEqual(ComparableField<R, T> field, T value) {
        return new QueryCondition<R>(field.getJooqField().compare(getJooqComparator(Comparator.EQUALS), value));
    };

    /**
     * Creates the condition <code>field &lt;&gt; value</code>.
     *
     * @param field the field to compare
     * @param value the value to compare with
     * @return the new condition
     */
    public static <R extends Record, T> QueryCondition<R> isNotEqual(ComparableField<R, T> field, T value) {
        return new QueryCondition<R>(field.getJooqField().compare(getJooqComparator(Comparator.NOT_EQUALS), value));
    };

    /**
     * Creates the condition <code>field &lt; value</code>.
     *
     * @param field the field to compare
     * @param value the value to compare with
     * @return the new condition
     */
    public static <R extends Record, T> QueryCondition<R> isLess(ComparableField<R, T> field, T value) {
        return new QueryCondition<R>(field.getJooqField().compare(getJooqComparator(Comparator.LESS), value));
    };

    /**
     * Creates the condition <code>field &lt;= value</code>.
     *
     * @param field the field to compare
     * @param value the value to compare with
     * @return the new condition
     */
    public static <R extends Record, T> QueryCondition<R> isLessOrEqual(ComparableField<R, T> field, T value) {
        return new QueryCondition<R>(field.getJooqField().compare(getJooqComparator(Comparator.LESS_OR_EQUAL), value));
    };

    /**
     * Creates the condition <code>field &gt; value</code>.
     *
     * @param field the field to compare
     * @param value the value to compare with
     * @return the new condition
     */
    public static <R extends Record, T> QueryCondition<R> isGreater(ComparableField<R, T> field, T value) {
        return new QueryCondition<R>(field.getJooqField().compare(getJooqComparator(Comparator.GREATER), value));
    };

    /**
     * Creates the condition <code>field &gt;= value</code>.
     *
     * @param field the field to compare
     * @param value the value to compare with
     * @return the new condition
     */
    public static <R extends Record, T> QueryCondition<R> isGreaterOrEqual(ComparableField<R, T> field, T value) {
        return new QueryCondition<R>(field.getJooqField().compare(getJooqComparator(Comparator.GREATER_OR_EQUAL), value));
    };

    /**
     * Creates the condition <code>field IS DISTINCT FROM value (null-safe not equal)</code>.
     *
     * @param field the field to compare
     * @param value the value to compare with
     * @return the new condition
     */
    public static <R extends Record, T> QueryCondition<R> isDistinctFrom(ComparableField<R, T> field, T value) {
        return new QueryCondition<R>(field.getJooqField().compare(getJooqComparator(Comparator.IS_DISTINCT_FROM), value));
    };

    /**
     * Creates the condition <code>field IS NOT DISTINCT FROM value (null-safe equal)</code>.
     *
     * @param field the field to compare
     * @param value the value to compare with
     * @return the new condition
     */
    public static <R extends Record, T> QueryCondition<R> isNotDistinctFrom(ComparableField<R, T> field, T value) {
        return new QueryCondition<R>(field.getJooqField().compare(getJooqComparator(Comparator.IS_NOT_DISTINCT_FROM), value));
    };

    /**
     * Creates the condition <code>field LIKE value</code>.
     *
     * @param field the field to compare
     * @param value the pattern to match
     * @return the new condition
     */
    public static <R extends Record, T> QueryCondition<R> isLike(ComparableField<R, T> field, T value) {
        return new QueryCondition<R>(field.getJooqField().compare(getJooqComparator(Comparator.LIKE), value));
    };

    /**
     * Creates the condition <code>field NOT LIKE value</code>.
     *
     * @param field the field to compare
     * @param value the pattern to match
     * @return the new condition
     */
    public static <R extends Record, T> QueryCondition<R> isNotLike(ComparableField<R, T> field, T value) {
        return new QueryCondition<R>(field.getJooqField().compare(getJooqComparator(Comparator.NOT_LIKE), value));
    };

    /**
     * Creates the condition <code>field LIKE value, ignoring case</code>.
     *
     * @param field the field to compare
     * @param value the pattern to match
     * @return the new condition
     */
    public static <R extends Record, T> QueryCondition<R> isLikeIgnoreCase(ComparableField<R, T> field, T value) {
        return new QueryCondition<R>(field.getJooqField().compare(getJooqComparator(Comparator.LIKE_IGNORE_CASE), value));
    };

    /**
     * Creates the condition <code>field NOT LIKE value, ignoring case</code>.
     *
     * @param field the field to compare
     * @param value the pattern to match
     * @return the new condition
     */
    public static <R extends Record, T> QueryCondition<R> isNotLikeIgnoreCase(ComparableField<R, T> field, T value) {
        return new QueryCondition<R>(field.getJooqField().compare(getJooqComparator(Comparator.NOT_LIKE_IGNORE_CASE), value));
    };

    /**
     * Creates the condition <code>field SIMILAR TO value</code>.
     *
     * @param field the field to compare
     * @param value the pattern to match
     * @return the new condition
     */
    public static <R extends Record, T> QueryCondition<R> isSimilarTo(ComparableField<R, T> field, T value) {
        return new QueryCondition<R>(field.getJooqField().compare(getJooqComparator(Comparator.SIMILAR_TO), value));
    };

    /**
     * Creates the condition <code>field NOT SIMILAR TO value</code>.
     *
     * @param field the field to compare
     * @param value the pattern to match
     * @return the new condition
     */
    public static <R extends Record, T> QueryCondition<R> isNotSimilarTo(ComparableField<R, T> field, T value) {
        return new QueryCondition<R>(field.getJooqField().compare(getJooqComparator(Comparator.NOT_SIMILAR_TO), value));
    };

    /**
     * Creates the condition <code>field IS NULL</code>.
     *
     * @param field the field to test
     * @return the new condition
     */
    public static <R extends Record, T> QueryCondition<R> isNull(ComparableField<R, T> field) {
        return new QueryCondition<R>(field.getJooqField().isNull());
    }

    /**
     * Creates the condition <code>field IS NOT NULL</code>.
     *
     * @param field the field to test
     * @return the new condition
     */
    public static <R extends Record, T> QueryCondition<R> isNotNull(ComparableField<R, T> field) {
        return new QueryCondition<R>(field.getJooqField().isNotNull());
    }

    /**
     * Creates the condition <code>field IN (values)</code>. An empty collection matches no rows.
     *
     * @param field the field to test
     * @param values the values to match
     * @return the new condition
     */
    public static <R extends Record, T> QueryCondition<R> isIn(ComparableField<R, T> field, Collection<? extends T> values) {
        Field<T> jooqField = field.getJooqField();
        return new QueryCondition<R>(jooqField.in(values));
    }

    /**
     * Creates the condition <code>field NOT IN (values)</code>.
     *
     * @param field the field to test
     * @param values the values to exclude
     * @return the new condition
     */
    public static <R extends Record, T> QueryCondition<R> notIn(ComparableField<R, T> field, Collection<? extends T> values) {
        Field<T> jooqField = field.getJooqField();
        return new QueryCondition<R>(jooqField.notIn(values));
    }

    /**
     * Combines conditions so that all of them must match.
     *
     * @param queryConditions the conditions to combine
     * @return the combined condition, or a condition that matches every row if none are given
     */
    public static <R extends Record> QueryCondition<R> and(QueryCondition<R> ... queryConditions ) {
        if (queryConditions == null || queryConditions.length == 0)
            return new QueryCondition(DSL.noCondition());

        return new QueryCondition(DSL.and(queryArrayToJooqList(queryConditions)));
    }

    /**
     * Combines conditions so that at least one of them must match.
     *
     * @param queryConditions the conditions to combine
     * @return the combined condition, or a condition that matches every row if none are given
     */
    public static <R extends Record> QueryCondition<R> or(QueryCondition<R> ... queryConditions ) {
        if (queryConditions == null || queryConditions.length == 0)
            return new QueryCondition(DSL.noCondition());

        return new QueryCondition(DSL.or(queryArrayToJooqList(queryConditions)));
    }

    private static <R extends Record> List<Condition> queryArrayToJooqList(QueryCondition<R>[] queryConditions) {
        List<Condition> jooqList = new ArrayList<>();
        for (QueryCondition<R> queryCondition : queryConditions) {
            jooqList.add(queryCondition.getCondition());
        }
        return jooqList;
    }
    private Condition condition = DSL.noCondition();

    private QueryCondition(Condition condition) {
        this.condition = condition;
    }

    Condition getCondition() {
        return condition;
    }

    private static org.jooq.Comparator getJooqComparator(Comparator comparator) {
        return switch (comparator) {
            case EQUALS -> org.jooq.Comparator.EQUALS;
            case NOT_EQUALS -> org.jooq.Comparator.NOT_EQUALS;
            case LESS -> org.jooq.Comparator.LESS;
            case LESS_OR_EQUAL -> org.jooq.Comparator.LESS_OR_EQUAL;
            case GREATER -> org.jooq.Comparator.GREATER;
            case GREATER_OR_EQUAL -> org.jooq.Comparator.GREATER_OR_EQUAL;
            case IS_DISTINCT_FROM -> org.jooq.Comparator.IS_DISTINCT_FROM;
            case IS_NOT_DISTINCT_FROM -> org.jooq.Comparator.IS_NOT_DISTINCT_FROM;
            case LIKE -> org.jooq.Comparator.LIKE;
            case NOT_LIKE -> org.jooq.Comparator.NOT_LIKE;
            case SIMILAR_TO -> org.jooq.Comparator.SIMILAR_TO;
            case NOT_SIMILAR_TO -> org.jooq.Comparator.NOT_SIMILAR_TO;
            case LIKE_IGNORE_CASE -> org.jooq.Comparator.LIKE_IGNORE_CASE;
            case NOT_LIKE_IGNORE_CASE -> org.jooq.Comparator.NOT_LIKE_IGNORE_CASE;
        };
    }

}
