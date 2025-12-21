package DB;

import DB.storage.PageStore;
import DB.storage.TableLayout;

import java.io.IOException;
import java.io.Serializable;

public class ClusteringKeySearch extends SearchStrategy {
    public static DBVector<Record> Search(SQLTerm query, String[] keys, Record prototype)
            throws IOException, ClassNotFoundException, CloneNotSupportedException, DBAppException {
        Table table = DBApp.getTable(query._strTableName);
        PageStore store = new PageStore(new TableLayout(DBApp.currentDBFile));
        return Search(query, table, store);
    }

    public static DBVector<Record> Search(SQLTerm query, Table table, PageStore store)
            throws IOException, ClassNotFoundException, DBAppException {
        DBVector<Record> result = new DBVector<>();
        String tableName = table.getName();
        int numberOfPages = store.pageCount(tableName);
        if (numberOfPages == 0) {
            return result;
        }
        @SuppressWarnings("unchecked")
        Comparable<Object> value = (Comparable<Object>) query.getValue();
        String operator = query.getOperator();
        if (value == null) {
            return result;
        }

        if ("=".equals(operator)) {
            int pageNumber = store.findPageNumber(tableName, value);
            Page page = store.deserialize(tableName, pageNumber);
            Record found = page.findByPrimaryKey((Serializable) value);
            if (found != null) {
                result.add(found);
            }
            return result;
        }

        int startPage = 0;
        int endPage = numberOfPages - 1;
        if (">".equals(operator) || ">=".equals(operator)) {
            startPage = store.findPageNumber(tableName, value);
        } else if ("<".equals(operator) || "<=".equals(operator)) {
            endPage = store.findPageNumber(tableName, value);
        }

        for (int pageNumber = startPage; pageNumber <= endPage; pageNumber++) {
            Page page = store.deserialize(tableName, pageNumber);
            for (Record record : page.getRecords()) {
                if (matches(query, record, table.getKeys())) {
                    result.add(record);
                }
            }
        }
        return result;
    }
}
