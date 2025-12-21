package DB.storage;

import DB.Table;

import java.io.File;
import java.io.IOException;

/**
 * Loads and persists {@link Table} objects (schema, size and index roots).
 */
public class TableRepository {
    private final TableLayout layout;

    public TableRepository(TableLayout layout) {
        this.layout = layout;
    }

    public Table load(String tableName) throws IOException, ClassNotFoundException {
        return Serializer.deserialize(layout.tableFile(tableName), Table.class);
    }

    public void save(String tableName, Table table) throws IOException {
        Serializer.serialize(table, layout.tableFile(tableName));
    }

    public boolean exists(String tableName) {
        return layout.tableFile(tableName).exists();
    }

    public File tableFile(String tableName) {
        return layout.tableFile(tableName);
    }
}
