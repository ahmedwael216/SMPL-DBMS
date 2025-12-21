package DB;

public abstract class SearchStrategy {
    public static int getColIndex(String[] keys, String colName) {
        for (int i = 0; i < keys.length; i++) {
            if (keys[i].equals(colName)) {
                return i;
            }
        }
        return -1;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    public static boolean expressionEval(String operator, Comparable left, Comparable right) {
        if (left == null || right == null) {
            return false;
        }
        int comparison = left.compareTo(right);
        switch (operator) {
            case "=":
                return comparison == 0;
            case ">":
                return comparison > 0;
            case ">=":
                return comparison >= 0;
            case "<":
                return comparison < 0;
            case "<=":
                return comparison <= 0;
            case "!=":
                return comparison != 0;
            default:
                return false;
        }
    }

    public static boolean matches(SQLTerm term, Record record, String[] keys) {
        int columnIndex = getColIndex(keys, term.getColumnName());
        if (columnIndex < 0) {
            return false;
        }
        Object stored = record.getItem(columnIndex);
        Object expected = term.getValue();
        if (stored == null || expected == null) {
            return false;
        }
        return expressionEval(term.getOperator(), (Comparable) stored, (Comparable) expected);
    }
}
