package DB.storage;

import java.io.File;

/**
 * Single source of truth for where database, table and page files live.
 */
public final class TableLayout {
    private final File dbDirectory;

    public TableLayout(File dbDirectory) {
        this.dbDirectory = dbDirectory;
    }

    public File getDatabaseDirectory() {
        return dbDirectory;
    }

    public File configFile() {
        return new File(dbDirectory, "DBApp.config");
    }

    public File tableDirectory(String tableName) {
        return new File(dbDirectory, tableName.toLowerCase());
    }

    public File tableFile(String tableName) {
        String name = tableName.toLowerCase();
        return new File(tableDirectory(name), name + ".ser");
    }

    public File pageFile(String tableName, int pageIndex) {
        return new File(tableDirectory(tableName), pageIndex + ".ser");
    }

    public File metadataFile(String tableName) {
        return new File(tableDirectory(tableName), "metadata.csv");
    }
}
