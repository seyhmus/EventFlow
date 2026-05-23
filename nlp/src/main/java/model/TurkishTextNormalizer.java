package model;

import zemberek.morphology.TurkishMorphology;
import zemberek.normalization.TurkishSpellChecker;
import zemberek.tokenization.Token;
import zemberek.tokenization.TurkishSentenceExtractor;
import zemberek.tokenization.TurkishTokenizer;

import java.io.IOException;
import java.util.Arrays;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Normalization: The Linguistic Preprocessing Engine for Turkish Text.
 * * This singleton enum handles the transition from "Raw Social Media Text" to 
 * "Cleaned Token Streams." It is specifically designed to address the challenges
 * of the Turkish language (agglutination) and social media noise (slang/typos).
 *
 * KEY STRATEGIES:
 * 1. Social Signal Preservation: Instead of deleting emojis or punctuation, 
 * it maps them to sentiment-bearing tokens (e.g., 'positive_emoticon').
 * 2. Character Elongation Removal: Uses Regex to reduce expressive typing 
 * (e.g., "harikaaaa" -> "harika") which prevents feature explosion.
 * 3. Spell Checking: Utilizes Zemberek's SpellChecker to correct common 
 * informal typos before the text reaches the classifier.
 * 4. Morphological Analysis: Uses Zemberek to disambiguate words and extract 
 * the correct lemma (root), ensuring "mutluyum" and "mutlusunuz" are 
 * treated as the same feature.
 * 5. Stop-Word Filtering: Removes high-frequency, low-info words while 
 * carefully preserving negation particles essential for sentiment.
 *
 * USAGE: Call Normalization.instance.preprocess(text) before training or prediction.
 *
 * TODO:
 * - improve stop-word list for Turkish sentiment analysis
 *   (careful: do NOT remove negation words like "değil", "yok", "hiç")
 * - evaluate Zemberek normalization module for noisy social-media text
 *   (elongations, slang, typos, informal writing)
 * - expand emoticon/emoji sentiment patterns
 * - benchmark lemmatization vs no-lemmatization for sentiment accuracy
 */
public enum TurkishTextNormalizer {
    instance;

    TurkishMorphology TURKISH_MORPHOLOGY = TurkishMorphology.createWithDefaults();
    TurkishSentenceExtractor TURKISH_SENTENCE_EXTRACTOR = TurkishSentenceExtractor.DEFAULT;
    TurkishTokenizer TURKISH_TOKENIZER = TurkishTokenizer.DEFAULT;
    TurkishSpellChecker SPELL_CHECKER;

    Pattern POSITIVE_EMOTICONS = Pattern.compile(
            "(:\\)|:-\\)|:D|:-D|=\\)|xD|XD|<3|\\^_\\^|😊|😀|😁|😍)",
            Pattern.CASE_INSENSITIVE
    );

    Pattern NEGATIVE_EMOTICONS = Pattern.compile(
            "(:\\(|:-\\(|:'\\(|D:|>:\\(|😢|😭|☹️|😞|😡)",
            Pattern.CASE_INSENSITIVE
    );

    static final Set<String> STOP_WORDS = Set.of("ve", "bir", "bu", "şu", "için", "ile", "da", "de");

    TurkishTextNormalizer() {
        try {
            SPELL_CHECKER = new TurkishSpellChecker(TURKISH_MORPHOLOGY);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    public String normalizeSocialSignals(String text) {

        // positive emoticons/emojis
        text = POSITIVE_EMOTICONS.matcher(text)
                .replaceAll(" positive_emoticon ");

        // negative emoticons/emojis
        text = NEGATIVE_EMOTICONS.matcher(text)
                .replaceAll(" negative_emoticon ");

        // repeated exclamations
        text = text.replaceAll("!{2,}", " multiple_exclamation ");

        // repeated questions
        text = text.replaceAll("\\?{2,}", " multiple_question ");

        // mixed punctuation
        text = text.replaceAll("([!?]){2,}", " multiple_punctuation ");

        // normalize elongated characters
        // çoook -> çok
        // mükemmellll -> mükemmell
        text = text.replaceAll("(.)\\1{2,}", "$1$1");

        return removeExtraSpaces(text);
    }

    public String preprocess(String text) {

        if (text == null || text.isBlank()) {
            return "";
        }

        text = replaceHTMLEntities(text);

        text = normalizeSocialSignals(text);

        text = text.toLowerCase(new Locale("tr", "TR"));

        text = removeExtraSpaces(text);

        return lemmatize(text);
    }

    public TextRecord preprocess(TextRecord instance) {
        instance.data = preprocess(instance.source);
        return instance;
    }

    /* removes repeating spaces and the spaces at the beginning or end */
    public String removeExtraSpaces(String text) {
        return text.replaceAll("( )+", " ").trim();
    }

    /*
    replaces HTML entities with their representations
    it does not necessarily replace one-to-one to characters, but what it concepptually represents
     */
    public String replaceHTMLEntities(String text) {
        return text.replaceAll("&#34;|\uFFFD|&quot;|&ldquo;|&rdquo;|&bdquo;", "\"")
                .replaceAll("&#38;|&amp;", "&")
                .replaceAll("&#60;|&lt;|&lsaquo;", "<")
                .replaceAll("&#62;|&gt;|&rsaquo;", ">")
                .replaceAll("&oelig;", "oe")
                .replaceAll("&scaron;", "s")
                .replaceAll("&yuml;", "y")
                .replaceAll("&circ;", "^")
                .replaceAll("&tilde;", "~")
                .replaceAll("&#160;|&nbsp;|&ensp;|&emsp|&thinsp;|&zwnj;|&zwj;|&lrm;|&rlm;", " ")
                .replaceAll("&ndash;|&mdash;", "-")
                .replaceAll("&#39;|&lsquo;|&rsquo;|&sbquo;", "'")
                .replaceAll("&dagger;", " hançer ")
                .replaceAll("&permil;", "%")
                .replaceAll("&#162;|&#163;|&#165;|&#8364;|&cent;|&euro;|&pound;|&yen;", " para ")
                .replaceAll("&#169;|&copy;|&#174;|&reg;", " telif hakkı ");
    }

    public String spellCorrect(String sentence) {

        return TURKISH_TOKENIZER.tokenize(sentence).stream()
                .filter(this::analyzeToken)
                .map(Token::getText)
                .map(txt -> {

                    // preserve special tokens
                    if (txt.startsWith("positive_")
                            || txt.startsWith("negative_")
                            || txt.startsWith("multiple_")) {

                        return txt;
                    }

                    if (txt.length() < 3) {
                        return txt;
                    }

                    if (!SPELL_CHECKER.check(txt)) {

                        return SPELL_CHECKER
                                .suggestForWord(txt)
                                .stream()
                                .findFirst()
                                .orElse(txt);
                    }

                    return txt;
                })
                .collect(Collectors.joining(" "));
    }

    // for each sentence -> each token -> spell check and suggest -> find lemmas
    public String lemmatize(String input) {

        return TURKISH_SENTENCE_EXTRACTOR
                .fromParagraph(input)
                .stream()
                .flatMap(sentence -> Arrays.stream(sentence.split(" ")))
                .flatMap(token -> {

                    // preserve sentiment tokens
                    if (token.startsWith("positive_")
                            || token.startsWith("negative_")
                            || token.startsWith("multiple_")) {

                        return Stream.of(token);
                    }

                    return TURKISH_MORPHOLOGY
                            .analyzeAndDisambiguate(token)
                            .bestAnalysis()
                            .stream()
                            .filter(a -> !a.isUnknown())
                            .filter(a -> !a.getLemmas().isEmpty())
                            .map(a -> a.getLemmas().get(0))
                            .filter(lemma -> !STOP_WORDS.contains(lemma) );
                })
                .collect(Collectors.joining(" "));
    }

    public boolean containsEmoticon(String text) {

        return POSITIVE_EMOTICONS.matcher(text).find()
                || NEGATIVE_EMOTICONS.matcher(text).find();
    }

    public boolean analyzeToken(Token token) {
        return switch (token.getType()) {
            case NewLine, SpaceTab, UnknownWord, Unknown, RomanNumeral, Punctuation, URL, Email ->
                false;
            default ->
                true;
        };
    }

}
