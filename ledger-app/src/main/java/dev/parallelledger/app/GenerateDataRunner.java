package dev.parallelledger.app;

import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import dev.parallelledger.etl.generator.SourceDataGenerator;

/** With the "generate" profile the application fills the source tables and exits. */
@Component
@Profile("generate")
class GenerateDataRunner implements ApplicationRunner {

    private final SourceDataGenerator generator;

    GenerateDataRunner(SourceDataGenerator generator) {
        this.generator = generator;
    }

    @Override
    public void run(ApplicationArguments args) {
        generator.generate();
    }
}
