package org.babyfish.jimmer.sql.model.microservice;

import java.util.List;

import org.babyfish.jimmer.sql.Entity;
import org.babyfish.jimmer.sql.Id;
import org.babyfish.jimmer.sql.ManyToMany;
import org.babyfish.jimmer.sql.Table;

@Entity(microServiceName = "product-service")
@Table(name = "MS_PRODUCT")
public interface Product {

    @Id
    long id();

    String name();

    @ManyToMany(mappedBy = "products")
    List<OrderItem> orderItems();
}
