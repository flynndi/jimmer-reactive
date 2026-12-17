package io.github.flynndi.jimmer.reactive.quarkus.example.entity;

import java.util.List;

import org.babyfish.jimmer.sql.Entity;
import org.babyfish.jimmer.sql.ManyToOne;
import org.babyfish.jimmer.sql.OneToMany;
import org.babyfish.jimmer.sql.OrderedProp;
import org.jspecify.annotations.Nullable;

@Entity
public interface TreeNode extends BaseEntity {
    String name();

    @Nullable
    @ManyToOne
    TreeNode parent();

    @OneToMany(mappedBy = "parent", orderedProps = @OrderedProp("name"))
    List<TreeNode> childNodes();
}
