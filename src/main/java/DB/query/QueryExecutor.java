package DB.query;

import DB.ClusteringKeySearch;
import DB.DBAppException;
import DB.DBVector;
import DB.LinearSearch;
import DB.Node;
import DB.OctTreeIndexSearch;
import DB.Record;
import DB.SQLTerm;
import DB.SearchStrategy;
import DB.Table;
import DB.storage.PageStore;
import DB.storage.TableLayout;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Evaluates a conjunction/disjunction of {@link SQLTerm}s against a table.
 * AND binds tighter than OR/XOR; within an AND group the octree index is used
 * when all three of its columns are constrained.
 */
public class QueryExecutor {
    private final Table table;
    private final PageStore store;

    public QueryExecutor(Table table, TableLayout layout) {
        this.table = table;
        this.store = new PageStore(layout);
    }

    public DBVector<Record> execute(SQLTerm[] terms, String[] operators)
            throws DBAppException, IOException, ClassNotFoundException {
        if (terms == null || terms.length == 0) {
            throw new DBAppException("No SQL terms provided");
        }
        if (operators == null) {
            operators = new String[0];
        }
        if (operators.length != terms.length - 1) {
            throw new DBAppException("Number of operators must be the number of terms minus one");
        }

        List<List<SQLTerm>> groups = new ArrayList<>();
        List<String> groupOperators = new ArrayList<>();
        List<SQLTerm> currentGroup = new ArrayList<>();
        currentGroup.add(terms[0]);
        for (int i = 0; i < operators.length; i++) {
            String operator = operators[i].toUpperCase();
            if (!operator.equals("AND") && !operator.equals("OR") && !operator.equals("XOR")) {
                throw new DBAppException("Unsupported operator: " + operators[i]);
            }
            if (operator.equals("AND")) {
                currentGroup.add(terms[i + 1]);
            } else {
                groups.add(currentGroup);
                groupOperators.add(operator);
                currentGroup = new ArrayList<>();
                currentGroup.add(terms[i + 1]);
            }
        }
        groups.add(currentGroup);

        DBVector<Record> result = evaluateConjunction(groups.get(0));
        for (int i = 0; i < groupOperators.size(); i++) {
            DBVector<Record> next = evaluateConjunction(groups.get(i + 1));
            result = SetOperations.apply(groupOperators.get(i), result, next);
        }
        return result;
    }

    private DBVector<Record> evaluateConjunction(List<SQLTerm> terms)
            throws DBAppException, IOException, ClassNotFoundException {
        DBVector<Record> indexed = tryIndex(terms);
        if (indexed != null) {
            return indexed;
        }
        DBVector<Record> result = null;
        for (SQLTerm term : terms) {
            DBVector<Record> termResult = evaluateTerm(term);
            result = result == null ? termResult : SetOperations.and(result, termResult);
        }
        return result == null ? new DBVector<>() : result;
    }

    private DBVector<Record> tryIndex(List<SQLTerm> terms)
            throws DBAppException, IOException, ClassNotFoundException {
        for (Map.Entry<String, Node> entry : table.getTableIndices().entrySet()) {
            String[] indexColumns = entry.getKey().split(",");
            if (indexColumns.length != 3) {
                continue;
            }
            SQLTerm[] indexTerms = new SQLTerm[3];
            boolean usable = true;
            for (int i = 0; i < 3; i++) {
                SQLTerm match = findTerm(terms, indexColumns[i]);
                if (match == null || !supportsIndex(match.getOperator())) {
                    usable = false;
                    break;
                }
                indexTerms[i] = match;
            }
            if (!usable) {
                continue;
            }
            DBVector<Record> candidates = OctTreeIndexSearch.Search(indexTerms, table, entry.getValue(), store);
            DBVector<Record> filtered = new DBVector<>();
            for (Record record : candidates) {
                if (matchesAll(record, terms)) {
                    filtered.add(record);
                }
            }
            return filtered;
        }
        return null;
    }

    private boolean supportsIndex(String operator) {
        return "=".equals(operator) || ">".equals(operator) || ">=".equals(operator)
                || "<".equals(operator) || "<=".equals(operator);
    }

    private SQLTerm findTerm(List<SQLTerm> terms, String column) {
        for (SQLTerm term : terms) {
            if (term.getColumnName().equals(column)) {
                return term;
            }
        }
        return null;
    }

    private boolean matchesAll(Record record, List<SQLTerm> terms) {
        for (SQLTerm term : terms) {
            if (!SearchStrategy.matches(term, record, table.getKeys())) {
                return false;
            }
        }
        return true;
    }

    private DBVector<Record> evaluateTerm(SQLTerm term)
            throws DBAppException, IOException, ClassNotFoundException {
        if (term.getColumnName().equals(table.getKeys()[0])) {
            return ClusteringKeySearch.Search(term, table, store);
        }
        return LinearSearch.Search(term, table, store);
    }
}
