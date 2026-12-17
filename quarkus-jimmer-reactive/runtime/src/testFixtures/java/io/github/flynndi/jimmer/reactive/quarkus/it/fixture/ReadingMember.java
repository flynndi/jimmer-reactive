package io.github.flynndi.jimmer.reactive.quarkus.it.fixture;

import java.util.List;

import org.babyfish.jimmer.sql.Entity;
import org.babyfish.jimmer.sql.Id;
import org.babyfish.jimmer.sql.JoinTable;
import org.babyfish.jimmer.sql.ManyToMany;
import org.babyfish.jimmer.sql.Table;

@Entity
@Table(name = "jr_reading_member")
public interface ReadingMember {
    @Id
    long id();

    @ManyToMany
    @JoinTable(name = "jr_member_follow", joinColumnName = "member_id", inverseJoinColumnName = "followed_id")
    List<ReadingMember> following();
}
