package org.babyfish.jimmer.sql.model.time;

import java.time.LocalDateTime;

import org.babyfish.jimmer.sql.DatabaseValidationIgnore;
import org.babyfish.jimmer.sql.Entity;
import org.babyfish.jimmer.sql.Id;

@DatabaseValidationIgnore
@Entity
public interface Log {

    @Id
    long id();

    LocalDateTime createdTime();
}
