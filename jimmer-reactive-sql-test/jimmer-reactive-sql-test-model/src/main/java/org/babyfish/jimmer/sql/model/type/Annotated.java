package org.babyfish.jimmer.sql.model.type;

import java.util.List;

import org.babyfish.jimmer.sql.Id;
import org.babyfish.jimmer.sql.MappedSuperclass;

@MappedSuperclass
public interface Annotated {

    @Id
    long id();

    List<AnnotationNode> annotations();
}
