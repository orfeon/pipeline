package com.mercari.solution.util.pipeline.udf;

import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.schema.Function;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.schema.impl.AggregateFunctionImpl;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.schema.impl.ScalarFunctionImpl;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlFunctionCategory;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlIdentifier;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlOperator;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlOperatorTable;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlSyntax;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.fun.SqlLibrary;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.fun.SqlLibraryOperatorTableFactory;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.validate.SqlNameMatcher;

import java.io.Serializable;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * User-defined function registration for {@code Query}: serializable
 * descriptors (a class name + method name travel to the workers; the Calcite
 * function objects are built reflectively at setup time) covering:
 *
 * <ul>
 *   <li><b>Scalar UDFs</b> — every public static method of the class with the
 *       given method name becomes an overload of the SQL function.</li>
 *   <li><b>Aggregate UDFs (UDAF)</b> — a class following Calcite's accumulator
 *       convention: {@code A init()}, {@code A add(A, V...)}, optional
 *       {@code A merge(A, A)}, {@code R result(A)} (public instance methods,
 *       public zero-arg constructor).</li>
 * </ul>
 *
 * <p>Register function names in UPPERCASE: the outer query resolves names
 * case-insensitively (BigQuery lex), but a function used <em>inside a
 * correlated LATERAL block</em> is re-planned from generated SQL whose
 * unquoted identifiers are uppercased — an uppercase registration matches both.
 */
public final class UserDefinedFunctions {

    /** Serializable descriptor of one UDF (scalar when {@code methodName} != null). */
    public record FunctionSpec(String name, String className, String methodName)
            implements Serializable {
    }

    private UserDefinedFunctions() {
    }

    /** A scalar UDF: all public static overloads of {@code clazz.methodName}. */
    public static FunctionSpec scalar(String name, Class<?> clazz, String methodName) {
        return new FunctionSpec(name, clazz.getName(), methodName);
    }

    /** An aggregate UDF: {@code clazz} follows the init/add[/merge]/result convention. */
    public static FunctionSpec aggregate(String name, Class<?> clazz) {
        return new FunctionSpec(name, clazz.getName(), null);
    }

    /**
     * The operator table of every query: Calcite's standard operators plus the
     * BigQuery library, <em>minus</em> the library operators that a built-in
     * replaces ({@link ParseDateTimeFunctions}). A built-in must not share a
     * name with an operator of this table (two candidates break overload
     * resolution), so a replaced operator is removed here and the built-in
     * resolves through the schema instead. The outer query and the LATERAL
     * block evaluator must both use this table.
     */
    public static SqlOperatorTable libraryOperatorTable() {
        return LibraryOperatorTable.INSTANCE;
    }

    /**
     * A filtering view rather than a rebuilt table: the library table's own lookup must stay
     * in charge (a table rebuilt from the operator list no longer resolves COUNT(*)).
     * Stateless, so one instance (built on first use) serves every query.
     */
    private static final class LibraryOperatorTable implements SqlOperatorTable {

        private static final LibraryOperatorTable INSTANCE = new LibraryOperatorTable();

        private final SqlOperatorTable library = SqlLibraryOperatorTableFactory.INSTANCE
                .getOperatorTable(SqlLibrary.STANDARD, SqlLibrary.BIG_QUERY);

        @Override
        public void lookupOperatorOverloads(
                final SqlIdentifier opName,
                final SqlFunctionCategory category,
                final SqlSyntax syntax,
                final List<SqlOperator> operatorList,
                final SqlNameMatcher nameMatcher) {
            final List<SqlOperator> found = new ArrayList<>();
            library.lookupOperatorOverloads(opName, category, syntax, found, nameMatcher);
            addNotReplaced(found, operatorList);
        }

        @Override
        public List<SqlOperator> getOperatorList() {
            final List<SqlOperator> operators = new ArrayList<>();
            addNotReplaced(library.getOperatorList(), operators);
            return operators;
        }

        private static void addNotReplaced(final List<SqlOperator> from, final List<SqlOperator> to) {
            for (final SqlOperator operator : from) {
                if (!ParseDateTimeFunctions.NAMES.contains(operator.getName())) {
                    to.add(operator);
                }
            }
        }
    }

    /**
     * Materializes the descriptors into Calcite functions (name → overloads),
     * prepending the built-in functions ({@link DateTimeFunctions}, the
     * {@code SEQ_*} sequence-pattern family: {@link SequenceMatchFunctions
     * SEQ_MATCH / SEQ_MATCH_STEPS}, {@link SequenceFoldFunctions SEQ_FOLD /
     * SEQ_FOLD_INT}, {@link SequenceCollectFunctions SEQ_COLLECT},
     * {@link SequenceSplitFunctions SEQ_SPLIT},
     * {@link SequenceFunnelFunctions SEQ_FUNNEL / SEQ_RETENTION},
     * {@link SequenceDriftFunctions SEQ_PAGE_HINKLEY / SEQ_CUSUM},
     * {@link SequenceSmoothFunctions SEQ_EXP_SMOOTH / SEQ_HOLT}, and the
     * analytics built-ins {@link QuantileFunctions QUANTILE},
     * {@link ApproxDistinctFunctions APPROX_DISTINCT},
     * {@link ArrayTransformFunctions ARRAY_DIFFERENCE(_INT) /
     * ARRAY_CUM_SUM(_INT) / ARRAY_COMPACT / ARRAY_DISTINCT},
     * {@link TimeBucketFunctions TIME_BUCKET},
     * {@link DecayFunctions DECAY_SUM / DECAY_AVG / DECAY_COUNT},
     * {@link StatFunctions BETA_SAMPLE}, {@link MathFunctions DIV},
     * {@link ParseDateTimeFunctions PARSE_DATE / PARSE_TIME / PARSE_DATETIME /
     * PARSE_TIMESTAMP}, {@link JsonFunctions JSON_TO_MAP / JSON_ENTRIES},
     * and the linear-algebra/model
     * built-ins {@link MatrixFunctions COSINE_SIMILARITY / MATRIX_MULTIPLY /
     * MATRIX_SOLVE / MAHALANOBIS / POLY_FIT / LINEAR_REG / BAYES_LINREG /
     * LINREG_PREDICT / BAYES_PREDICT / AS_DOUBLE_ARRAY}). For ARG_MAX /
     * ARG_MIN use Calcite's standard operators (implemented natively by the
     * enumerable runtime) — a same-name user aggregate would break overload
     * resolution.
     */
    public static Map<String, List<Function>> build(List<FunctionSpec> specs) {
        final Map<String, List<Function>> functions = new LinkedHashMap<>();
        for (final Map.Entry<String, Function> entry : DateTimeFunctions.functions()) {
            functions.computeIfAbsent(entry.getKey(), k -> new ArrayList<>())
                    .add(entry.getValue());
        }
        final List<Map.Entry<String, Function>> sequenceFamily = new ArrayList<>();
        sequenceFamily.addAll(SequenceMatchFunctions.builtIns());
        sequenceFamily.addAll(SequenceFoldFunctions.builtIns());
        sequenceFamily.addAll(SequenceCollectFunctions.builtIns());
        sequenceFamily.addAll(SequenceSplitFunctions.builtIns());
        sequenceFamily.addAll(SequenceFunnelFunctions.builtIns());
        sequenceFamily.addAll(SequenceDriftFunctions.builtIns());
        sequenceFamily.addAll(SequenceSmoothFunctions.builtIns());
        sequenceFamily.addAll(QuantileFunctions.builtIns());
        sequenceFamily.addAll(ApproxDistinctFunctions.builtIns());
        sequenceFamily.addAll(ArrayTransformFunctions.builtIns());
        sequenceFamily.addAll(TimeBucketFunctions.builtIns());
        sequenceFamily.addAll(DecayFunctions.builtIns());
        sequenceFamily.addAll(StatFunctions.builtIns());
        sequenceFamily.addAll(MathFunctions.builtIns());
        sequenceFamily.addAll(ParseDateTimeFunctions.builtIns());
        sequenceFamily.addAll(MatrixFunctions.builtIns());
        sequenceFamily.addAll(JsonFunctions.builtIns());
        for (final Map.Entry<String, Function> entry : sequenceFamily) {
            functions.computeIfAbsent(entry.getKey(), k -> new ArrayList<>())
                    .add(entry.getValue());
        }
        for (final FunctionSpec spec : specs) {
            final Class<?> clazz;
            try {
                clazz = Class.forName(spec.className());
            } catch (final ClassNotFoundException e) {
                throw new IllegalStateException(
                        "UDF class not found: " + spec.className(), e);
            }
            final List<Function> overloads =
                    functions.computeIfAbsent(spec.name(), k -> new ArrayList<>());
            if (spec.methodName() != null) {
                boolean found = false;
                for (final Method method : clazz.getMethods()) {
                    if (method.getName().equals(spec.methodName())
                            && Modifier.isStatic(method.getModifiers())) {
                        overloads.add(ScalarFunctionImpl.create(method));
                        found = true;
                    }
                }
                if (!found) {
                    throw new IllegalStateException("scalar UDF '" + spec.name()
                            + "': no public static method '" + spec.methodName()
                            + "' on " + spec.className());
                }
            } else {
                final Function aggregate = AggregateFunctionImpl.create(clazz);
                if (aggregate == null) {
                    throw new IllegalStateException("aggregate UDF '" + spec.name() + "': "
                            + spec.className() + " does not follow the accumulator convention"
                            + " (public zero-arg constructor + init/add[/merge]/result)");
                }
                overloads.add(aggregate);
            }
        }
        return functions;
    }
}
