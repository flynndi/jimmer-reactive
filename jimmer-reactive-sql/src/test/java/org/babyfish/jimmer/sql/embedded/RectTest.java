// Jimmer Reactive: Exercise shared model and metadata behavior independently of JDBC.
package org.babyfish.jimmer.sql.embedded;

import org.babyfish.jimmer.sql.common.Tests;
import org.babyfish.jimmer.sql.common.Tests;
import org.babyfish.jimmer.sql.model.Immutables;
import org.babyfish.jimmer.sql.model.embedded.Rect;
import org.babyfish.jimmer.sql.model.embedded.dto.RectFlatView;
import org.babyfish.jimmer.sql.model.embedded.dto.RectFoldView;
import org.babyfish.jimmer.sql.model.embedded.dto.RectView;
import org.junit.jupiter.api.Test;

public class RectTest extends Tests {

    @Test
    public void testRectView() {
        Rect rect = Immutables.createRect(draft -> {
            draft.applyLeftTop(leftTop -> leftTop.setX(1).setY(4));
            draft.applyRightBottom(rightBottom -> rightBottom.setX(9).setY(16));
        });
        RectView view = new RectView(rect);
        Tests.assertContentEquals(
                "RectView(" +
                        "--->leftTop=RectView.TargetOf_leftTop(x=1, y=4), " +
                        "--->rightBottom=RectView.TargetOf_rightBottom(x=9, y=16)" +
                        ")",
                view
        );
        Tests.assertContentEquals(
                "{\"leftTop\":{\"x\":1,\"y\":4},\"rightBottom\":{\"x\":9,\"y\":16}}",
                view.toImmutable()
        );
    }

    @Test
    public void testRectFlatView() {
        Rect rect = Immutables.createRect(draft -> {
            draft.applyLeftTop(leftTop -> leftTop.setX(1).setY(4));
            draft.applyRightBottom(rightBottom -> rightBottom.setX(9).setY(16));
        });
        RectFlatView view = new RectFlatView(rect);
        Tests.assertContentEquals(
                "RectFlatView(ltX=1, ltY=4, rbX=9, rbY=16)",
                view
        );
        Tests.assertContentEquals(
                "{\"leftTop\":{\"x\":1,\"y\":4},\"rightBottom\":{\"x\":9,\"y\":16}}",
                view.toImmutable()
        );
    }

    @Test
    public void testRectFoldView() {
        Rect rect = Immutables.createRect(draft -> {
            draft.applyLeftTop(leftTop -> leftTop.setX(1).setY(4));
            draft.applyRightBottom(rightBottom -> rightBottom.setX(9).setY(16));
        });
        RectFoldView view = new RectFoldView(rect);
        Tests.assertContentEquals(
                "RectFoldView(" +
                        "--->leftTopPoint=RectFoldView.TargetOf_leftTopPoint(x=1, y=4), " +
                        "--->rightBottomPoint=RectFoldView.TargetOf_rightBottomPoint(x=9, y=16)" +
                        ")",
                view
        );
        Tests.assertContentEquals(
                "{\"leftTop\":{\"x\":1,\"y\":4},\"rightBottom\":{\"x\":9,\"y\":16}}",
                view.toImmutable()
        );
    }

}
