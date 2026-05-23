package entities;

import java.util.ArrayList;
import java.util.List;

/**
 *
 * @author seyhmus
 */
public class Author extends Entity {

    public final List<Author> followers = new ArrayList<>();
    public final List<Author> friends = new ArrayList<>();
    public final List<DataRecord> records = new ArrayList<>();
    public final List<DataRecord> favorited = new ArrayList<>();

    public double rank;

    public Author() {
    }

    public Author(long id) {
        this.id = String.valueOf(id);
    }

}
