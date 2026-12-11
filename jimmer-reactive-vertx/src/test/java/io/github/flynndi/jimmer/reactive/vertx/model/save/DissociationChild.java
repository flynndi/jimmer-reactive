package io.github.flynndi.jimmer.reactive.vertx.model.save;

import org.babyfish.jimmer.sql.DissociateAction;
import org.babyfish.jimmer.sql.Entity;
import org.babyfish.jimmer.sql.Id;
import org.babyfish.jimmer.sql.LogicalDeleted;
import org.babyfish.jimmer.sql.ManyToOne;
import org.babyfish.jimmer.sql.OnDissociate;
import org.jspecify.annotations.Nullable;

@Entity
public interface DissociationChild {

    @Id long id();

    @Nullable
    @ManyToOne
    @OnDissociate(DissociateAction.DELETE)
    DissociationParent parent();

    @LogicalDeleted("true")
    boolean deleted();
}
