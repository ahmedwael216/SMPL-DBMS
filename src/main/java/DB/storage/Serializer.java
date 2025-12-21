package DB.storage;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;

/**
 * Generic Java-serialization helper used for tables and pages.
 */
public final class Serializer {
    private Serializer() {
    }

    public static void serialize(Object object, File file) throws IOException {
        File parent = file.getParentFile();
        if (parent != null && !parent.exists()) {
            parent.mkdirs();
        }
        try (FileOutputStream fileOut = new FileOutputStream(file);
             ObjectOutputStream out = new ObjectOutputStream(fileOut)) {
            out.writeObject(object);
        }
    }

    @SuppressWarnings("unchecked")
    public static <T> T deserialize(File file, Class<T> type) throws IOException, ClassNotFoundException {
        try (FileInputStream fileIn = new FileInputStream(file);
             ObjectInputStream in = new ObjectInputStream(fileIn)) {
            Object object = in.readObject();
            return (T) object;
        }
    }
}
