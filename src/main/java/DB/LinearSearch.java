package DB;

import DB.storage.PageStore;
import DB.storage.TableLayout;

import java.io.IOException;

public class LinearSearch extends SearchStrategy {
    public static DBVector<Record> Search(SQLTerm query, String[] keys)
            throws IOException, ClassNotFoundException, DBAppException {
        Table table = DBApp.getTable(query._strTableName);
        PageStore store = new PageStore(new TableLayout(DBApp.currentDBFile));
        return Search(query, table, store);
    }

    public static DBVector<Record> Search(SQLTerm query, Table table, PageStore store)
            throws IOException, ClassNotFoundException, DBAppException {
        DBVector<Record> result = new DBVector<>();
        String tableName = table.getName();
        int numberOfPages = store.pageCount(tableName);
        for (int pageNumber = 0; pageNumber < numberOfPages; pageNumber++) {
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
