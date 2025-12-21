package DB;

import DB.index.IndexManager;
import DB.storage.PageStore;
import DB.storage.TableLayout;
import DB.storage.TableRepository;

import java.io.IOException;
import java.util.LinkedList;

/**
 * Compatibility facade over the storage layer. New code should use
 * {@link PageStore} and {@link TableRepository} directly.
 */
public class TablePersistence {
    private static TableLayout layout() {
        return new TableLayout(DBApp.currentDBFile);
    }

    public static int getNumberOfPagesForTable(String name) {
        return Table.getNumberOfPagesForTable(name);
    }

    public void setNumberOfPagesForTable(String name, int x) {
        Table.setNumberOfPagesForTable(name, x);
    }

    public static void insertIntoIndex(String tableName, Record record, int pageNumber) throws DBAppException {
        try {
            TableRepository repository = new TableRepository(layout());
            Table table = repository.load(tableName);
            IndexManager.insert(table, record, pageNumber);
            repository.save(tableName, table);
        } catch (IOException | ClassNotFoundException e) {
            throw new DBAppException("Could not update index: " + e.getMessage());
        }
    }

    public static void deleteSingleRecordFromIndex(String tableName, Record record, int pageNumber) throws DBAppException {
        try {
            TableRepository repository = new TableRepository(layout());
            Table table = repository.load(tableName);
            IndexManager.remove(table, record, pageNumber);
            repository.save(tableName, table);
        } catch (IOException | ClassNotFoundException e) {
            throw new DBAppException("Could not update index: " + e.getMessage());
        }
    }

    public static void deleteFromIndex(String tableName, Record record) throws DBAppException {
        try {
            TableRepository repository = new TableRepository(layout());
            Table table = repository.load(tableName);
            IndexManager.removeAll(table, record);
            repository.save(tableName, table);
        } catch (IOException | ClassNotFoundException e) {
            throw new DBAppException("Could not update index: " + e.getMessage());
        }
    }

    public void insert(String tableName, Record record)
            throws DBAppException, IOException, ClassNotFoundException {
        TableRepository repository = new TableRepository(layout());
        Table table = repository.load(tableName);
        new PageStore(layout()).insert(table, record);
        repository.save(tableName, table);
    }

    public int delete(String tableName, Record record)
            throws DBAppException, IOException, ClassNotFoundException {
        TableRepository repository = new TableRepository(layout());
        Table table = repository.load(tableName);
        int deleted = new PageStore(layout()).delete(table, record);
        repository.save(tableName, table);
        return deleted;
    }

    public void update(String tableName, Record record)
            throws DBAppException, IOException, ClassNotFoundException {
        TableRepository repository = new TableRepository(layout());
        Table table = repository.load(tableName);
        new PageStore(layout()).update(table, record);
        repository.save(tableName, table);
    }

    public static int findPageNumber(int n, String tableName, Comparable pk)
            throws IOException, ClassNotFoundException {
        return new PageStore(layout()).findPageNumber(tableName, pk);
    }

    public void serialize(Page page, String tableName, int pageIndex) {
        try {
            new PageStore(layout()).serialize(tableName, page, pageIndex);
        } catch (IOException e) {
            throw new IllegalStateException("Could not serialize page " + pageIndex + " of table " + tableName, e);
        }
    }

    public Page deserialize(int pageIndex, String tableName) throws IOException, ClassNotFoundException {
        return new PageStore(layout()).deserialize(tableName, pageIndex);
    }

    public static String printTable(String tableName) throws IOException, ClassNotFoundException {
        Table table = new TableRepository(layout()).load(tableName);
        int[] max = table.getAllMaxValuesString();
        PageStore store = new PageStore(layout());
        int numberOfPages = store.pageCount(tableName);
        LinkedList<String> pages = new LinkedList<>();
        for (int i = 0; i < numberOfPages; i++) {
            pages.add(store.deserialize(tableName, i).printWithLength(max));
        }

        StringBuilder upDashes = new StringBuilder("┌");
        StringBuilder dashes = new StringBuilder("├");
        StringBuilder downDashes = new StringBuilder("└");
        for (int i = 0; i < max.length; i++) {
            int width = max[i];
            upDashes.append("─".repeat(width));
            dashes.append("─".repeat(width));
            downDashes.append("─".repeat(width));
            if (i != max.length - 1) {
                upDashes.append("┬");
                dashes.append("┼");
                downDashes.append("┴");
            }
        }
        upDashes.append("┐\n");
        dashes.append("┤\n");
        downDashes.append("┘\n");

        StringBuilder builder = new StringBuilder();
        for (String page : pages) {
            builder.append(upDashes);
            String[] lines = page.split("\n");
            for (int i = 0; i < lines.length; i++) {
                builder.append("│").append(lines[i]).append("│\n");
                if (i != lines.length - 1) {
                    builder.append(dashes);
                } else {
                    builder.append(downDashes);
                }
            }
        }
        return builder.toString();
    }
}
