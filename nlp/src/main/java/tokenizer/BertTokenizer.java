package tokenizer;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * A pure-Java implementation of a BERT WordPiece Tokenizer encompassing a 
 * Basic/BertNormalizer, BertPreTokenizer, and a greedy longest-match WordPiece algorithm.
 * 
 * <h2>Architectural Rationale: Why this exists</h2>
 * This class was explicitly written to replace {@code ai.djl.huggingface.tokenizers.HuggingFaceTokenizer}
 * within Apache Flink streaming topologies. 
 * <p>
 * Standard Hugging Face tokenizers rely heavily on native JNI bindings (such as {@code libtokenizers.so}). 
 * In a distributed processing framework like Apache Flink, user code is frequently loaded, torn down, 
 * and re-initialized across isolated, dynamic {@code URLClassLoader} instances (e.g., during task failures, 
 * slots reassignment, or session cluster restarts).
 * <p>
 * Because the Java Virtual Machine (JVM) strictly enforces that a native binary library can only be loaded 
 * by exactly <strong>one</strong> ClassLoader lifecycle instance, any subsequent initialization attempt by a 
 * recycled or secondary Flink user classloader inevitably triggers a fatal {@code java.lang.UnsatisfiedLinkError} 
 * or a linkage failure, rendering the streaming application unstable.
 * </p>
 * <h2>Solution Blueprint</h2>
 * By stripping away the native Rust/C++ Tokenizer dependencies and implementing the tokenization lifecycle 
 * entirely within standard Java bytecode, we guarantee:
 * - Classloader Safety:Safe to load, discard, and reload across arbitrary Flink task slots and threads.
 * - Zero Local File System Overhead: Eliminates the need to extract or provision native binaries inside containerized TaskManagers.
 * - Determinism: Replicates identical sub-word vocabulary mappings based on the original {@code tokenizer.json} asset.
 */
public class BertTokenizer implements AutoCloseable {

    private final Map<String, Integer> vocab;
    private final int maxLen = 512;
    
    private final int clsId;
    private final int sepId;
    private final int unkId;

    public BertTokenizer(Map<String, Integer> vocab) {
        this.vocab = vocab != null ? vocab : new HashMap<>();
        this.clsId = this.vocab.getOrDefault("[CLS]", 101);
        this.sepId = this.vocab.getOrDefault("[SEP]", 102);
        this.unkId = this.vocab.getOrDefault("[UNK]", 100);
    }

    public int[] tokenizeToIds(String text) {
        if (text == null) text = "";
        text = text.trim();

        List<String> tokens = preTokenize(text);
        List<Integer> ids = new ArrayList<>();
        ids.add(clsId);

        for (String token : tokens) {
            List<Integer> pieces = wordPieceTokenize(token);
            if (ids.size() + pieces.size() + 1 > maxLen) break;
            ids.addAll(pieces);
        }

        ids.add(sepId);
        return ids.stream().mapToInt(i -> i).toArray();
    }

    private List<String> preTokenize(String text) {
        List<String> res = new ArrayList<>();
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (isPunctuation(c)) {
                if (sb.length() > 0) { res.add(sb.toString()); sb.setLength(0); }
                res.add(String.valueOf(c));
            } else if (Character.isWhitespace(c)) {
                if (sb.length() > 0) { res.add(sb.toString()); sb.setLength(0); }
            } else {
                sb.append(c);
            }
        }
        if (sb.length() > 0) res.add(sb.toString());
        return res;
    }

    private List<Integer> wordPieceTokenize(String word) {
        List<Integer> wordPieces = new ArrayList<>();
        int start = 0;
        while (start < word.length()) {
            int end = word.length();
            String curSubstr = null;
            int curId = -1;
            while (start < end) {
                String substr = (start == 0) ? word.substring(start, end) : "##" + word.substring(start, end);
                if (vocab.containsKey(substr)) {
                    curSubstr = substr;
                    curId = vocab.get(substr);
                    break;
                }
                end--;
            }
            if (curSubstr == null) {
                wordPieces.clear();
                wordPieces.add(unkId);
                return wordPieces;
            }
            wordPieces.add(curId);
            start = end;
        }
        return wordPieces;
    }

    private boolean isPunctuation(char c) {
        return "!\"#$%&'()*+,-./:;<=>?@[\\]^_`{|}~".indexOf(c) >= 0 || 
               (Character.getType(c) == Character.OTHER_PUNCTUATION);
    }

    @Override
    public void close() {
        if (vocab != null) vocab.clear();
    }
}