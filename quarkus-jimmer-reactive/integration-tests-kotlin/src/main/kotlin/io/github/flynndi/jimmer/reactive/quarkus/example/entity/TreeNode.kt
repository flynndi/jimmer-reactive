package io.github.flynndi.jimmer.reactive.quarkus.example.entity

import org.babyfish.jimmer.sql.Entity
import org.babyfish.jimmer.sql.ManyToOne
import org.babyfish.jimmer.sql.OneToMany
import org.babyfish.jimmer.sql.OrderedProp

@Entity
interface TreeNode : BaseEntity {

    val name: String

    @ManyToOne val parent: TreeNode?

    @OneToMany(mappedBy = "parent", orderedProps = [OrderedProp("name")]) val childNodes: List<TreeNode>
}
