package org.babyfish.jimmer.sql.model.microservice;

import java.util.List;

import org.babyfish.jimmer.sql.*;
import org.jspecify.annotations.Nullable;

@Entity(microServiceName = "order-item-service")
@Table(name = "MS_ORDER_ITEM")
public interface OrderItem {

    @Id
    long id();

    String name();

    @ManyToOne
    @Nullable
    Order order();

    @ManyToMany
    @JoinTable(name = "MS_ORDER_ITEM_PRODUCT_MAPPING", joinColumnName = "ORDER_ITEM_ID", inverseJoinColumnName = "PRODUCT_ID")
    List<Product> products();
}
