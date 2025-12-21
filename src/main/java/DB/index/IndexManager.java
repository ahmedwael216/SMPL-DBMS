package DB.index;

import DB.DBAppException;
import DB.Node;
import DB.Point3D;
import DB.Record;
import DB.Table;

import java.util.Map;

/**
 * Keeps every octree index attached to a table in sync with the table's pages.
 */
public final class IndexManager {
    private IndexManager() {
    }

    public static int columnIndex(String[] keys, String columnName) {
        for (int i = 0; i < keys.length; i++) {
            if (keys[i].equals(columnName)) {
                return i;
            }
        }
        return -1;
    }

    private static boolean hasAllValues(Record record, String[] keys, String[] indexColumns, int[] indices) {
        for (int i = 0; i < indexColumns.length; i++) {
            indices[i] = columnIndex(keys, indexColumns[i]);
            if (indices[i] < 0 || record.getItem(indices[i]) == null) {
                return false;
            }
        }
        return true;
    }

    public static void insert(Table table, Record record, int pageNumber) throws DBAppException {
        if (table.getTableIndices().isEmpty()) {
            return;
        }
        String[] keys = table.getKeys();
        for (Map.Entry<String, Node> entry : table.getTableIndices().entrySet()) {
            String[] indexColumns = entry.getKey().split(",");
            int[] indices = new int[indexColumns.length];
            if (!hasAllValues(record, keys, indexColumns, indices)) {
                continue;
            }
            Node root = entry.getValue();
            Point3D<?> point = Table.createPoint(table, record, indexColumns);
            root.insert(point, pageNumber);
        }
    }

    public static void remove(Table table, Record record, int pageNumber) throws DBAppException {
        if (table.getTableIndices().isEmpty()) {
            return;
        }
        String[] keys = table.getKeys();
        for (Map.Entry<String, Node> entry : table.getTableIndices().entrySet()) {
            String[] indexColumns = entry.getKey().split(",");
            int[] indices = new int[indexColumns.length];
            if (!hasAllValues(record, keys, indexColumns, indices)) {
                continue;
            }
            Point3D<?> point = Table.createPoint(table, record, indexColumns);
            entry.getValue().delete(point, true, pageNumber);
        }
    }

    public static void removeAll(Table table, Record record) throws DBAppException {
        if (table.getTableIndices().isEmpty()) {
            return;
        }
        String[] keys = table.getKeys();
        for (Map.Entry<String, Node> entry : table.getTableIndices().entrySet()) {
            String[] indexColumns = entry.getKey().split(",");
            int[] indices = new int[indexColumns.length];
            if (!hasAllValues(record, keys, indexColumns, indices)) {
                continue;
            }
            Point3D<?> point = Table.createPoint(table, record, indexColumns);
            entry.getValue().delete(point, false, -1);
        }
    }

    public static void update(Table table, Record oldRecord, Record newRecord, int pageNumber) throws DBAppException {
        if (table.getTableIndices().isEmpty()) {
            return;
        }
        remove(table, oldRecord, pageNumber);
        insert(table, newRecord, pageNumber);
    }

    /**
     * Re-numbers every index reference after a page has been removed so that
     * references stay aligned with the compacted page files.
     */
    public static void shiftPagesAfterDeletion(Table table, int deletedPageIndex) {
        for (Node root : table.getTableIndices().values()) {
            root.shiftReferencesAfterDeletion(deletedPageIndex);
        }
    }
}
