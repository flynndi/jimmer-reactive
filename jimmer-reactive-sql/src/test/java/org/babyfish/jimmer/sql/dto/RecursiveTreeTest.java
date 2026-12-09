// Jimmer Reactive: Exercise shared model and metadata behavior independently of JDBC.
package org.babyfish.jimmer.sql.dto;

import org.babyfish.jimmer.sql.common.Tests;
import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.model.TreeNodeDraft;
import org.babyfish.jimmer.sql.model.dto.RecursiveTree;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;

public class RecursiveTreeTest extends Tests {

    @Test
    public void testDtoToEntity() {
        RecursiveTree tree = root(
                "food",
                tree(
                        "drinks",
                        tree("cocacola"),
                        tree("fenta")
                )
        );
        assertContentEquals(
                "{" +
                        "--->\"name\":\"food\"," +
                        "--->\"childNodes\":[" +
                        "--->--->{" +
                        "--->--->--->\"name\":\"drinks\"," +
                        "--->--->--->\"childNodes\":[" +
                        "--->--->--->--->{" +
                        "--->--->--->--->--->\"name\":\"cocacola\"," +
                        "--->--->--->--->--->\"childNodes\":[]" +
                        "--->--->--->--->},{" +
                        "--->--->--->--->--->\"name\":\"fenta\"," +
                        "--->--->--->--->--->\"childNodes\":[]" +
                        "--->--->--->--->}" +
                        "--->--->--->]" +
                        "--->--->}" +
                        "--->]" +
                        "}",
                tree.toEntity().toString()
        );
    }

    @Test
    public void testEntityToDto() {
        TreeNode treeNode = TreeNodeDraft.$.produce(food -> {
           food.setName("food").addIntoChildNodes(drinks -> {
               drinks.setName("drinks");
               drinks.addIntoChildNodes(cocacola -> {
                   cocacola.setName("Cococla");
               });
               drinks.addIntoChildNodes(fenta -> {
                   fenta.setName("Fenta");
               });
           });
        });
        assertContentEquals(
                "RecursiveTree(" +
                        "--->name=food, " +
                        "--->recursiveChildNodes=[" +
                        "--->--->RecursiveTree(" +
                        "--->--->--->name=drinks, " +
                        "--->--->--->recursiveChildNodes=[" +
                        "--->--->--->--->RecursiveTree(" +
                        "--->--->--->--->--->name=Cococla, " +
                        "--->--->--->--->--->recursiveChildNodes=null" +
                        "--->--->--->--->), " +
                        "--->--->--->--->RecursiveTree(" +
                        "--->--->--->--->--->name=Fenta, " +
                        "--->--->--->--->--->recursiveChildNodes=null" +
                        "--->--->--->--->)" +
                        "--->--->--->]" +
                        "--->--->)" +
                        "--->]" +
                        ")",
                new RecursiveTree(treeNode)
        );
    }

    @Test
    public void testEntityToDto2() {
        TreeNode treeNode = TreeNodeDraft.$.produce(food -> {
            food.setName("food").addIntoChildNodes(drinks -> {
                drinks.setName("drinks");
                drinks.addIntoChildNodes(cocacola -> {
                    cocacola.setName("Cococla");
                    cocacola.setChildNodes(Collections.emptyList());
                });
                drinks.addIntoChildNodes(fenta -> {
                    fenta.setName("Fenta");
                    fenta.setChildNodes(Collections.emptyList());
                });
            });
        });
        assertContentEquals(
                "RecursiveTree(" +
                        "--->name=food, " +
                        "--->recursiveChildNodes=[" +
                        "--->--->RecursiveTree(" +
                        "--->--->--->name=drinks, " +
                        "--->--->--->recursiveChildNodes=[" +
                        "--->--->--->--->RecursiveTree(" +
                        "--->--->--->--->--->name=Cococla, " +
                        "--->--->--->--->--->recursiveChildNodes=[]" +
                        "--->--->--->--->), " +
                        "--->--->--->--->RecursiveTree(" +
                        "--->--->--->--->--->name=Fenta, " +
                        "--->--->--->--->--->recursiveChildNodes=[]" +
                        "--->--->--->--->)" +
                        "--->--->--->]" +
                        "--->--->)" +
                        "--->]" +
                        ")",
                new RecursiveTree(treeNode)
        );
    }

    private static RecursiveTree root(String name, RecursiveTree ...childNodes) {
        RecursiveTree tree = new RecursiveTree();
        tree.setName(name);
        if (childNodes.length > 0) {
            tree.setRecursiveChildNodes(Arrays.asList(childNodes));
        }
        return tree;
    }

    private static RecursiveTree tree(String name, RecursiveTree ...childNodes) {
        RecursiveTree tree = new RecursiveTree();
        tree.setName(name);
        if (childNodes.length > 0) {
            tree.setRecursiveChildNodes(Arrays.asList(childNodes));
        }
        return tree;
    }
}
