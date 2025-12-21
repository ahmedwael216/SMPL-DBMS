package DB.config;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Properties;

/**
 * Encapsulates reading and writing the database configuration file
 * ({@code DBApp.config}). Table page counts and engine limits are stored here.
 */
public class ConfigStore {
    public static final String MAX_ROWS_KEY = "maximumNumberOfRows";
    public static final String MAX_ENTRIES_KEY = "maxEntriesCountNode";
    public static final String DATABASE_NAME_KEY = "databaseName";

    private final File configFile;

    public ConfigStore(File configFile) {
        this.configFile = configFile;
    }

    public File getConfigFile() {
        return configFile;
    }

    public boolean exists() {
        return configFile.exists();
    }

    public Properties load() throws IOException {
        Properties properties = new Properties();
        if (!configFile.exists()) {
            return properties;
        }
        try (InputStream in = new FileInputStream(configFile)) {
            properties.load(in);
        }
        return properties;
    }

    public void store(Properties properties, String comment) throws IOException {
        File parent = configFile.getParentFile();
        if (parent != null && !parent.exists()) {
            parent.mkdirs();
        }
        try (OutputStream out = new FileOutputStream(configFile)) {
            properties.store(out, comment);
        }
    }

    public void createDefaults(String databaseName, int maxRecordsPerPage, int maxEntriesPerNode) throws IOException {
        Properties properties = new Properties();
        properties.setProperty(DATABASE_NAME_KEY, databaseName);
        properties.setProperty(MAX_ROWS_KEY, String.valueOf(maxRecordsPerPage));
        properties.setProperty(MAX_ENTRIES_KEY, String.valueOf(maxEntriesPerNode));
        store(properties, "Database configuration");
    }

    public int getMaxRecordsPerPage() throws IOException {
        return Integer.parseInt(load().getProperty(MAX_ROWS_KEY, "200"));
    }

    public int getMaxEntriesPerNode() throws IOException {
        return Integer.parseInt(load().getProperty(MAX_ENTRIES_KEY, "4"));
    }

    public boolean tableExists(String tableName) throws IOException {
        return load().getProperty(pagesKey(tableName)) != null;
    }

    public int getTablePages(String tableName) throws IOException {
        String value = load().getProperty(pagesKey(tableName));
        return value == null ? 0 : Integer.parseInt(value);
    }

    public void setTablePages(String tableName, int pages) throws IOException {
        Properties properties = load();
        properties.setProperty(pagesKey(tableName), String.valueOf(pages));
        store(properties, null);
    }

    public void registerTable(String tableName) throws IOException {
        if (!tableExists(tableName)) {
            setTablePages(tableName, 0);
        }
    }

    private String pagesKey(String tableName) {
        return tableName.toLowerCase() + "TablePages";
    }
}
