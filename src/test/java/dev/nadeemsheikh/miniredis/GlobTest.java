package dev.nadeemsheikh.miniredis;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import dev.nadeemsheikh.miniredis.store.Glob;
import org.junit.Test;

public class GlobTest {

    @Test
    public void matchesRedisPatterns() {
        assertTrue(Glob.matches("*", "anything"));
        assertTrue(Glob.matches("h?llo", "hello"));
        assertTrue(Glob.matches("h*llo", "heeeello"));
        assertTrue(Glob.matches("h[ae]llo", "hallo"));
        assertFalse(Glob.matches("h[ae]llo", "hillo"));
        assertTrue(Glob.matches("h[^e]llo", "hallo"));
        assertFalse(Glob.matches("h[^e]llo", "hello"));
        assertTrue(Glob.matches("h[a-b]llo", "hbllo"));
        assertTrue(Glob.matches("user:\\*", "user:*"));
        assertFalse(Glob.matches("user:\\*", "user:1"));
        assertFalse(Glob.matches("a*b", "acd"));
        assertTrue(Glob.matches("", ""));
    }
}
