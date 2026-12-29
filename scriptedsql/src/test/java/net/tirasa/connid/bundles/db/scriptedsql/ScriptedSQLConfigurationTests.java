/*
 * ====================
 * DO NOT ALTER OR REMOVE COPYRIGHT NOTICES OR THIS HEADER.
 *
 * Copyright 2011 ConnId. All rights reserved.
 *
 * The contents of this file are subject to the terms of the Common Development
 * and Distribution License("CDDL") (the "License").  You may not use this file
 * except in compliance with the License.
 *
 * You can obtain a copy of the License at
 * http://opensource.org/licenses/cddl1.php
 * See the License for the specific language governing permissions and limitations
 * under the License.
 *
 * When distributing the Covered Code, include this CDDL Header Notice in each file
 * and include the License file at http://opensource.org/licenses/cddl1.php.
 * If applicable, add the following below this CDDL Header, with the fields
 * enclosed by brackets [] replaced by your own identifying information:
 * "Portions Copyrighted [year] [name of copyright owner]"
 * ====================
 */
package net.tirasa.connid.bundles.db.scriptedsql;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.identityconnectors.common.security.GuardedString;
import org.identityconnectors.framework.common.objects.ConnectorMessages;
import org.junit.jupiter.api.Test;

/**
 * Tests that ScriptedSQL script file names are confined to the configured script directory
 * and that absolute paths or path traversal components are rejected.
 */
public class ScriptedSQLConfigurationTests {

    private static ScriptedSQLConfiguration createConfiguration() {
        final ScriptedSQLConfiguration conf = new ScriptedSQLConfiguration();
        conf.setJdbcUrlTemplate("jdbc:mysql://%h:%p/%d");
        conf.setHost("localhost");
        conf.setPort("3306");
        conf.setDatabase("testdb");
        conf.setUser("testuser");
        conf.setPassword(new GuardedString("testpassword".toCharArray()));
        conf.setDatasource("test-ds");
        conf.setJndiProperties(new String[0]);
        conf.setConnectorMessages(new ConnectorMessages() {
            @Override
            public String format(final String key, final String dflt, final Object... args) {
                return dflt != null ? dflt : key;
            }
        });
        return conf;
    }

    @Test
    public void testRelativePathInsideScriptDirectoryIsAccepted() throws IOException {
        final Path scriptDir = Files.createTempDirectory("scriptedsql-script-dir-test");
        try {
            final Path scriptFile = scriptDir.resolve("TestScript.groovy");
            Files.writeString(scriptFile, "return true");

            final ScriptedSQLConfiguration conf = createConfiguration();
            conf.setScriptDirectory(scriptDir.toString());
            conf.setTestScriptFileName("TestScript.groovy");

            assertDoesNotThrow(conf::validate);
        } finally {
            Files.walk(scriptDir).
                    sorted(java.util.Comparator.reverseOrder()).
                    forEach(p -> {
                        try {
                            Files.delete(p);
                        } catch (IOException e) {
                            // ignore
                        }
                    });
        }
    }

    @Test
    public void testAbsolutePathIsRejected() throws IOException {
        final Path scriptDir = Files.createTempDirectory("scriptedsql-script-dir-test");
        try {
            final Path scriptFile = scriptDir.resolve("TestScript.groovy");
            Files.writeString(scriptFile, "return true");

            final ScriptedSQLConfiguration conf = createConfiguration();
            conf.setScriptDirectory(scriptDir.toString());
            conf.setTestScriptFileName(scriptFile.toAbsolutePath().toString());

            assertThrows(IllegalArgumentException.class, conf::validate);
        } finally {
            Files.walk(scriptDir).
                    sorted(java.util.Comparator.reverseOrder()).
                    forEach(p -> {
                        try {
                            Files.delete(p);
                        } catch (IOException e) {
                            // ignore
                        }
                    });
        }
    }

    @Test
    public void testPathTraversalIsRejected() throws IOException {
        final Path scriptDir = Files.createTempDirectory("scriptedsql-script-dir-test");
        try {
            final ScriptedSQLConfiguration conf = createConfiguration();
            conf.setScriptDirectory(scriptDir.toString());
            conf.setTestScriptFileName("../outside.groovy");

            assertThrows(IllegalArgumentException.class, conf::validate);
        } finally {
            Files.walk(scriptDir).
                    sorted(java.util.Comparator.reverseOrder()).
                    forEach(p -> {
                        try {
                            Files.delete(p);
                        } catch (IOException e) {
                            // ignore
                        }
                    });
        }
    }

    @Test
    public void testPathOutsideScriptDirectoryIsRejected() throws IOException {
        final Path scriptDir = Files.createTempDirectory("scriptedsql-script-dir-test");
        final Path otherDir = Files.createTempDirectory("scriptedsql-other-dir-test");
        try {
            final Path outsideFile = otherDir.resolve("outside.groovy");
            Files.writeString(outsideFile, "return true");

            final ScriptedSQLConfiguration conf = createConfiguration();
            conf.setScriptDirectory(scriptDir.toString());
            conf.setTestScriptFileName("../" + otherDir.getFileName() + "/outside.groovy");

            assertThrows(IllegalArgumentException.class, conf::validate);
        } finally {
            Files.walk(scriptDir).
                    sorted(java.util.Comparator.reverseOrder()).
                    forEach(p -> {
                        try {
                            Files.delete(p);
                        } catch (IOException e) {
                            // ignore
                        }
                    });
            Files.walk(otherDir).
                    sorted(java.util.Comparator.reverseOrder()).
                    forEach(p -> {
                        try {
                            Files.delete(p);
                        } catch (IOException e) {
                            // ignore
                        }
                    });
        }
    }

    @Test
    public void testNullFileNameIsAccepted() throws IOException {
        final Path scriptDir = Files.createTempDirectory("scriptedsql-script-dir-test");
        try {
            final ScriptedSQLConfiguration conf = createConfiguration();
            conf.setScriptDirectory(scriptDir.toString());
            conf.setTestScriptFileName(null);

            assertDoesNotThrow(conf::validate);
        } finally {
            Files.walk(scriptDir).
                    sorted(java.util.Comparator.reverseOrder()).
                    forEach(p -> {
                        try {
                            Files.delete(p);
                        } catch (IOException e) {
                            // ignore
                        }
                    });
        }
    }

    @Test
    public void testAllScriptFileNamesAreValidated() throws IOException {
        final Path scriptDir = Files.createTempDirectory("scriptedsql-script-dir-test");
        try {
            // Create all script files that are validated by validate()
            for (String name : new String[] {
                "CreateScript.groovy", "UpdateScript.groovy", "DeleteScript.groovy",
                "SearchScript.groovy", "SyncScript.groovy", "TestScript.groovy"
            }) {
                Files.writeString(scriptDir.resolve(name), "return true");
            }

            final ScriptedSQLConfiguration conf = createConfiguration();
            conf.setScriptDirectory(scriptDir.toString());
            conf.setCreateScriptFileName("CreateScript.groovy");
            conf.setUpdateScriptFileName("UpdateScript.groovy");
            conf.setDeleteScriptFileName("DeleteScript.groovy");
            conf.setSearchScriptFileName("SearchScript.groovy");
            conf.setSyncScriptFileName("SyncScript.groovy");
            conf.setTestScriptFileName("TestScript.groovy");

            assertDoesNotThrow(conf::validate);
        } finally {
            Files.walk(scriptDir).
                    sorted(java.util.Comparator.reverseOrder()).
                    forEach(p -> {
                        try {
                            Files.delete(p);
                        } catch (IOException e) {
                            // ignore
                        }
                    });
        }
    }
}
