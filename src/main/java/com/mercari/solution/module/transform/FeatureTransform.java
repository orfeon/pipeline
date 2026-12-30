package com.mercari.solution.module.transform;

import com.google.gson.GsonBuilder;
import com.google.gson.JsonObject;
import com.mercari.solution.MPipeline;
import com.mercari.solution.config.Config;
import com.mercari.solution.module.*;
import com.mercari.solution.module.Module;
import com.mercari.solution.util.domain.file.ResourceUtil;
import com.mercari.solution.util.pipeline.AssemblyEffects;
import com.mercari.solution.util.pipeline.OptionUtil;
import com.mercari.solution.util.pipeline.Union;
import com.mercari.solution.util.pipeline.feature.*;
import org.apache.beam.sdk.transforms.errorhandling.BadRecord;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * Declarative feature generation (docs/design/feature-dsl.md): row / context / sequence / population features with
 * availability-time leak checking against a sources contract. The spec is compiled by
 * {@link FeaturePlanCompiler} at assembly time (compile errors fail the pipeline) and executed as a
 * chain of stages by {@link FeatureStages}.
 */
@Transform.Module(name = "feature")
public class FeatureTransform extends Transform {

    private static final Logger LOG = LoggerFactory.getLogger(FeatureTransform.class);

    @Override
    public MCollectionTuple expand(final MCollectionTuple inputs, final MErrorHandler errorHandler) {

        final JsonObject rawParameters = Config.convertConfigJson(getParametersText(), Config.Format.json);
        final FeaturePlanService.Documents documents;
        try {
            documents = FeaturePlanService.resolve(rawParameters, getTemplateArgs());
        } catch (final IllegalArgumentException e) {
            throw new IllegalModuleException(getName(), "feature", e);
        }
        if (documents.sources() == null) {
            throw new IllegalModuleException(getName(), "feature", "parameters.sources is required (URI or inline sources definition)");
        }

        final Schema inputSchema = Union.createUnionSchema(inputs);
        final FeaturePlan plan = FeaturePlanCompiler.compile(documents.sources(), documents.parameters(), inputSchema.getFields());
        final List<String> errors = new ArrayList<>(plan.getDiagnostics().getErrorMessages());
        errors.addAll(FeatureStages.engineConstraints(plan, OptionUtil.isStreaming(inputs)));
        if (!errors.isEmpty()) {
            LOG.error("feature plan for {} failed:\n{}", getName(), plan.describe());
            throw new IllegalModuleException(getName(), "feature", errors);
        }
        if (inputs.getPipeline().getOptions().as(MPipeline.MPipelineOptions.class).getDryRun()) {
            // --dryRun: the plan report (stages, columns, hot-key audit SQL, diagnostics) is the deliverable, printed
            // once — the log goes to the same console, so logging it too shows every line of the report twice
            System.out.println("feature plan for " + getName() + ":\n" + plan.describe());
        } else {
            LOG.info("feature plan for {}:\n{}", getName(), plan.describe());
        }

        final DataType outputType = Optional.ofNullable(getOutputType()).orElse(DataType.AVRO);
        final Schema outputSchema = FeatureStages.createOutputSchema(plan, inputSchema, outputType);
        if (plan.getSpec().output.manifest != null && AssemblyEffects.allows(
                "transform " + getName() + " writes its manifest to " + plan.getSpec().output.manifest)) {
            // the data contract of the output table is decided here, so it is written here (a dry run too);
            // the run manifest (row counts, observedAt audit) is written by the engine at finalize
            final java.util.Set<String> passThrough = FeatureStages.passThroughInputs(plan, inputSchema);
            final List<Schema.Field> fields = inputSchema.getFields().stream().filter(f -> passThrough.contains(f.getName())).toList();
            final JsonObject manifest = plan.toManifest(fields, FeatureStages.artifactPaths(plan));
            final String uri = plan.getSpec().output.manifest;
            ResourceUtil.writeString(uri, new GsonBuilder().setPrettyPrinting().create().toJson(manifest));
            LOG.info("feature manifest for {} written to {} (planHash={}, outputHash={})", getName(), uri, plan.getHash(), plan.getOutputHash());
        }

        final PCollection<MElement> input = inputs
                .apply("Union", Union.flatten()
                        .withWaits(getWaits())
                        .withStrategy(getStrategy()));

        final FeatureStages.Result result = FeatureStages.apply(input, inputSchema, plan, outputSchema, getLoggings(), getFailFast());
        if (errorHandler != null) {
            for (final PCollection<BadRecord> failures : result.failures()) {
                errorHandler.addError(failures);
            }
        }
        return MCollectionTuple.of(result.output(), outputSchema);
    }

}
