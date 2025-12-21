package DB;

import DB.storage.PageStore;
import DB.storage.TableLayout;

import java.io.IOException;
import java.text.ParseException;

public class OctTreeIndexSearch extends SearchStrategy {
    public static DBVector<Record> Search(SQLTerm[] queries, String[] keys, Node indexRoot)
            throws DBAppException, IOException, ParseException, ClassNotFoundException {
        Table table = DBApp.getTable(queries[0]._strTableName);
        PageStore store = new PageStore(new TableLayout(DBApp.currentDBFile));
        return Search(queries, table, indexRoot, store);
    }

    public static DBVector<Record> Search(SQLTerm[] queries, Table table, Node indexRoot, PageStore store)
            throws DBAppException, IOException, ClassNotFoundException {
        SQLTerm firstQuery = queries[0];
        SQLTerm secondQuery = queries[1];
        SQLTerm thirdQuery = queries[2];

        Bound xBound = boundFor(firstQuery, table);
        Bound yBound = boundFor(secondQuery, table);
        Bound zBound = boundFor(thirdQuery, table);
        if (xBound == null || yBound == null || zBound == null) {
            return new DBVector<>();
        }

        DimRange xRange = new DimRange(xBound.min, xBound.max);
        DimRange yRange = new DimRange(yBound.min, yBound.max);
        DimRange zRange = new DimRange(zBound.min, zBound.max);

        DBVector<Integer> pageIndices = indexRoot.search(xRange, yRange, zRange,
                xBound.includeLeft, yBound.includeLeft, zBound.includeLeft,
                xBound.includeRight, yBound.includeRight, zBound.includeRight);

        return getPageRecords(pageIndices, table, queries, store);
    }

    private static class Bound {
        final Comparable<?> min;
        final Comparable<?> max;
        final boolean includeLeft;
        final boolean includeRight;

        Bound(Comparable<?> min, Comparable<?> max, boolean includeLeft, boolean includeRight) {
            this.min = min;
            this.max = max;
            this.includeLeft = includeLeft;
            this.includeRight = includeRight;
        }
    }

    private static Bound boundFor(SQLTerm query, Table table) throws DBAppException, IOException {
        String column = query.getColumnName();
        Comparable<?>[] minMax = Table.getMinMaxComparable(column, table);
        Comparable<?> columnMin = minMax[0];
        Comparable<?> columnMax = minMax[1];
        @SuppressWarnings("unchecked")
        Comparable<Object> value = (Comparable<Object>) query.getValue();
        if (value == null) {
            return null;
        }
        switch (query.getOperator()) {
            case "=":
                return new Bound(value, value, true, true);
            case ">":
                return new Bound(value, columnMax, false, true);
            case ">=":
                return new Bound(value, columnMax, true, true);
            case "<":
                return new Bound(columnMin, value, true, false);
            case "<=":
                return new Bound(columnMin, value, true, true);
            default:
                return null;
        }
    }

    public static DBVector<Record> getPageRecords(DBVector<Integer> pageIndices, Table table,
                                                  SQLTerm[] queries, PageStore store)
            throws IOException, ClassNotFoundException {
        DBVector<Record> result = new DBVector<>();
        String[] keys = table.getKeys();
        for (int pageIndex : pageIndices) {
            Page page = store.deserialize(table.getName(), pageIndex);
            for (Record record : page.getRecords()) {
                boolean matchesAll = true;
                for (SQLTerm query : queries) {
                    if (!matches(query, record, keys)) {
                        matchesAll = false;
                        break;
                    }
                }
                if (matchesAll) {
                    result.add(record);
                }
            }
        }
        return result;
    }
}
