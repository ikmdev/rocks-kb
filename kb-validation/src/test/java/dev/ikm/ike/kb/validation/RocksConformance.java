package dev.ikm.ike.kb.validation;

import dev.ikm.tinkar.common.id.PublicIds;
import dev.ikm.tinkar.common.service.internal.EntityStore;
import dev.ikm.tinkar.entity.EntityService;
import dev.ikm.tinkar.fixtures.PrimitiveDataServiceConformance;
import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** The provider conformance suite, with what both Rocks engines answer from their counters. */
abstract class RocksConformance extends PrimitiveDataServiceConformance {

    /** Both engines count a pattern's semantics from its counter; the count must stay the length of the list. */
    @Test
    void aPatternsCountIsTheLengthOfItsList() {
        World world = makeWorld();
        World other = makeWorld();
        for (int expected = 1; expected <= 5; expected++) {
            assertEquals(expected, EntityStore.current().countSemanticsOfPattern(world.pattern().nid()));
            assertEquals(expected, EntityStore.current().semanticNidsOfPattern(world.pattern().nid()).length);
            EntityService.get().nidForSemantic(world.pattern().publicId(), PublicIds.of(UUID.randomUUID()));
        }
        assertEquals(1, EntityStore.current().countSemanticsOfPattern(other.pattern().nid()),
                "another pattern's count is its own");
    }

    @Test
    void whatIsNotAPatternIsNotCounted() {
        World world = makeWorld();
        assertThrows(IllegalStateException.class,
                () -> EntityStore.current().countSemanticsOfPattern(world.concept().nid()));
    }
}
