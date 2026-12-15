// Jimmer Reactive: Move the test model to its consuming module.
package io.github.flynndi.jimmer.reactive.vertx.model.offline.embedded;

import org.babyfish.jimmer.Formula;
import org.babyfish.jimmer.sql.Embeddable;
import org.babyfish.jimmer.sql.PropOverride;

@Embeddable
public interface Rect {

    @PropOverride(prop = "x", columnName = "`LEFT`")
    @PropOverride(prop = "y", columnName = "TOP")
    Point leftTop();

    @PropOverride(prop = "x", columnName = "`RIGHT`")
    @PropOverride(prop = "y", columnName = "BOTTOM")
    Point rightBottom();

    @Formula(dependencies = { "leftTop.x", "leftTop.y", "rightBottom.x", "rightBottom.y" })
    default double area() {
        return (rightBottom().x() - leftTop().x()) * (rightBottom().y() - leftTop().y());
    }
}
