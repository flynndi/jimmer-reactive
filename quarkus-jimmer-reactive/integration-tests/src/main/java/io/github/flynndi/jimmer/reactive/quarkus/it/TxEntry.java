package io.github.flynndi.jimmer.reactive.quarkus.it;

import org.babyfish.jimmer.sql.Entity;
import org.babyfish.jimmer.sql.Id;
import org.babyfish.jimmer.sql.Table;

@Entity
@Table(name = "jr_tx_entry")
public interface TxEntry {
    @Id
    long id();
}
