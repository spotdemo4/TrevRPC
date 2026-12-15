package zip.trev.trevrpc.buildlogic;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import javax.inject.Inject;
import org.gradle.api.DefaultTask;
import org.gradle.api.GradleException;
import org.gradle.api.file.ConfigurableFileCollection;
import org.gradle.api.file.DirectoryProperty;
import org.gradle.api.file.FileSystemOperations;
import org.gradle.api.provider.ListProperty;
import org.gradle.api.provider.Property;
import org.gradle.api.tasks.Input;
import org.gradle.api.tasks.InputDirectory;
import org.gradle.api.tasks.InputFiles;
import org.gradle.api.tasks.OutputDirectory;
import org.gradle.api.tasks.PathSensitive;
import org.gradle.api.tasks.PathSensitivity;
import org.gradle.api.tasks.TaskAction;
import org.gradle.process.ExecOperations;
import org.gradle.work.DisableCachingByDefault;

/**
 * Generates the Java messages and the TrevRPC Kotlin clients of {@link #getSchemas() schemas} with
 * {@code protoc} from {@code PATH} and the {@code protoc-gen-trevrpc-kotlin} this build installs, as an
 * application generates them. Given {@link #getValidationRulesPlugin() protoc-gen-protovalidate-javalite},
 * it also generates the classes that embed the schemas' compiled {@code buf.validate} rules, beside the
 * messages.
 */
@DisableCachingByDefault(because = "The output depends on the protoc binary on PATH")
public abstract class GenerateProtoSources extends DefaultTask {
    /** The include root the {@link #getSchemas() schemas} are relative to. */
    @InputDirectory
    @PathSensitive(PathSensitivity.RELATIVE)
    public abstract DirectoryProperty getSchemaRoot();

    /** Further include roots, in order, for the files the schemas import. */
    @InputFiles
    @PathSensitive(PathSensitivity.RELATIVE)
    public abstract ConfigurableFileCollection getImportRoots();

    /** The schemas to generate, relative to {@link #getSchemaRoot()}. */
    @Input
    public abstract ListProperty<String> getSchemas();

    /** Whether the messages are generated for protobuf-javalite, as Android apps generate them, rather than protobuf-java. */
    @Input
    public abstract Property<Boolean> getLite();

    /** The installation of {@code protoc-gen-trevrpc-kotlin}, with its launcher under {@code bin/}. */
    @InputDirectory
    @PathSensitive(PathSensitivity.RELATIVE)
    public abstract DirectoryProperty getGeneratorInstall();

    /**
     * The executable JAR of {@code protoc-gen-protovalidate-javalite}, which compiles the schemas'
     * {@code buf.validate} rules into a Java class for each schema; empty to generate none.
     */
    @InputFiles
    @PathSensitive(PathSensitivity.NONE)
    public abstract ConfigurableFileCollection getValidationRulesPlugin();

    /**
     * The parameters of {@code protoc-gen-protovalidate-javalite}, such as {@code allow_compilation_errors},
     * which carries rules that can't be compiled to the runtime instead of failing.
     */
    @Input
    public abstract ListProperty<String> getValidationRulesParameters();

    @OutputDirectory
    public abstract DirectoryProperty getJavaOutput();

    @OutputDirectory
    public abstract DirectoryProperty getKotlinOutput();

    public GenerateProtoSources() {
        getValidationRulesParameters().convention(List.of());
    }

    @Inject
    protected abstract ExecOperations getExec();

    @Inject
    protected abstract FileSystemOperations getFileSystem();

    @TaskAction
    public void generate() throws IOException {
        File javaOutput = getJavaOutput().get().getAsFile();
        File kotlinOutput = getKotlinOutput().get().getAsFile();
        for (File output : List.of(javaOutput, kotlinOutput)) {
            getFileSystem().delete(spec -> spec.delete(output));
            Files.createDirectories(output.toPath());
        }

        List<String> command = new ArrayList<>();
        command.add("protoc");
        command.add("--proto_path=" + getSchemaRoot().get().getAsFile());
        for (File root : getImportRoots()) command.add("--proto_path=" + root);
        command.add("--java_out=" + (getLite().get() ? "lite:" : "") + javaOutput);
        File generator = getGeneratorInstall().get().file("bin/protoc-gen-trevrpc-kotlin").getAsFile();
        command.add("--plugin=protoc-gen-trevrpc-kotlin=" + generator);
        command.add("--trevrpc-kotlin_out=" + kotlinOutput);
        if (!getValidationRulesPlugin().isEmpty()) {
            File launcher = launcher(getValidationRulesPlugin().getSingleFile());
            command.add("--plugin=protoc-gen-protovalidate-javalite=" + launcher);
            String parameters = String.join(",", getValidationRulesParameters().get());
            command.add("--protovalidate-javalite_out=" + (parameters.isEmpty() ? "" : parameters + ":") + javaOutput);
        }
        command.addAll(getSchemas().get());
        getExec().exec(spec -> spec.commandLine(command));
    }

    /**
     * An executable that runs {@code jar} with the Java that runs this build, since protoc runs
     * plugins as executables and the plugin is published as an executable JAR.
     */
    private File launcher(File jar) throws IOException {
        File java = new File(System.getProperty("java.home"), "bin/java");
        File launcher = new File(getTemporaryDir(), "protoc-gen-protovalidate-javalite");
        String script = "#!/bin/sh\nexec " + quote(java.getPath()) + " -jar " + quote(jar.getPath()) + " \"$@\"\n";
        Files.write(launcher.toPath(), script.getBytes(StandardCharsets.UTF_8));
        if (!launcher.setExecutable(true)) throw new GradleException("cannot make " + launcher + " executable");
        return launcher;
    }

    /** {@code value} as one word of a POSIX shell command. */
    private static String quote(String value) {
        return "'" + value.replace("'", "'\\''") + "'";
    }
}
