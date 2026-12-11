package io.github.flynndi.jimmer.reactive.kt.model

import org.babyfish.jimmer.sql.Column
import org.babyfish.jimmer.sql.Entity
import org.babyfish.jimmer.sql.Id
import org.babyfish.jimmer.sql.ManyToOne
import org.babyfish.jimmer.sql.OneToMany
import org.babyfish.jimmer.sql.OrderedProp

@Entity
interface TreeNode {
    @Id
    @Column(name = "NODE_ID")
    val id: Long
    val name: String

    @ManyToOne
    val parent: TreeNode?

    @OneToMany(mappedBy = "parent", orderedProps = [OrderedProp("id")])
    val childNodes: List<TreeNode>
}
