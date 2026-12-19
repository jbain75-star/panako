package be.panako.strategy.panako;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;

class PanakoBandCountTest {
    @Test
    void ignoresAnExtraLowpassBandBeforeSelectingAndPackingPeaks() {
        var withoutLowpass = fingerprints(false);
        assertEquals(1, withoutLowpass.size());
        assertEquals(withoutLowpass, fingerprints(true));
    }

    private List<Long> fingerprints(boolean lowpass) {
        int bands = 510;
        List<float[]> frames = new ArrayList<>();
        for (int t = 0; t < 64; t++) {
            var frame = new float[bands + (lowpass ? 1 : 0)];
            if (t == 20) frame[507] = 1;
            if (t == 25) frame[382] = 1;
            if (t == 30) frame[301] = 1;
            if (lowpass && t == 20) frame[bands] = 10;
            frames.add(frame);
        }
        var processor = new PanakoEventPointProcessor(8192);
        try {
            processor.processMagnitudes(frames);
            return processor.getFingerprints().stream().map(PanakoFingerprint::hash).collect(Collectors.toList());
        } finally {
            processor.processingFinished();
        }
    }
}
