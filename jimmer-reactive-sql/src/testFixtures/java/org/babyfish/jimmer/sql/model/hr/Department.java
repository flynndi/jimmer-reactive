package org.babyfish.jimmer.sql.model.hr;

import java.util.List;

import org.babyfish.jimmer.Formula;
import org.babyfish.jimmer.jackson.JsonConverter;
import org.babyfish.jimmer.jackson.LongToStringConverter;
import org.babyfish.jimmer.sql.*;

@Entity
@KeyUniqueConstraint(noMoreUniqueConstraints = true)
public interface Department {

    @Id
    @JsonConverter(LongToStringConverter.class)
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    long id();

    @Key
    @JsonConverter(ConverterForIssue937.class)
    String name();

    @LogicalDeleted
    long deletedMillis();

    @OneToMany(mappedBy = "department")
    List<Employee> employees();

    @IdView("employees")
    List<Long> employeeIds();

    @Formula(sql = "(select count(*) from employee where department_id = %alias.id)")
    long employeeCount();
}
