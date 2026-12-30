package com.mercari.solution.util.pipeline;

import java.util.Collection;
import java.util.function.Supplier;

/**
 * What loading a config and assembling its pipeline does besides reading: a source can move the position of its
 * subscription, create its replication slot, or run statements of the config to find out its schema. A dry run loads
 * and assembles, so it does all of this too.
 *
 * <p>The code that does such a thing asks here first. It may, unless the caller works {@link #without} effects: the
 * agent of the Pipeline Builder does so in every call that the user did not approve.
 *
 * <p>This holds for the calling thread, which is the one that loads and assembles. A running pipeline has threads of
 * its own and is not affected.
 */
public final class AssemblyEffects {

    /** How the message of {@link #require} begins. The system prompt of the agent explains it to the model. */
    public static final String REFUSED = "Refused, because this does more than read";

    private static final ThreadLocal<Collection<String>> LEFT_OUT = new ThreadLocal<>();

    private AssemblyEffects() {}

    /**
     * Loads or assembles without effects.
     *
     * @param leftOut receives the effects that assembling went on without
     */
    public static <T> T without(final Collection<String> leftOut, final Supplier<T> action) {
        final Collection<String> outer = LEFT_OUT.get();
        LEFT_OUT.set(leftOut);
        try {
            return action.get();
        } finally {
            if(outer == null) {
                LEFT_OUT.remove();
            } else {
                LEFT_OUT.set(outer);
            }
        }
    }

    /**
     * Asks for an effect that assembling can go on without.
     *
     * @param effect what would happen, for the user to read
     * @return whether the caller may do it. If not, the caller leaves it out.
     */
    public static boolean allows(final String effect) {
        final Collection<String> leftOut = LEFT_OUT.get();
        if(leftOut == null) {
            return true;
        }
        leftOut.add(effect);
        return false;
    }

    /**
     * Asks for an effect that assembling cannot go on without, and ends it with an exception if the caller may not.
     *
     * @param effect what would happen, for the user to read
     */
    public static void require(final String effect) {
        if(LEFT_OUT.get() != null) {
            throw new IllegalStateException(REFUSED + ": " + effect);
        }
    }

}
