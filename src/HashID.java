package src;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

public class HashID {
	/**
	 * Computes the SHA-256 hash for a given string.
	 */
	public static byte[] computeHashID(String s) throws Exception {
		if (s == null || s.isEmpty()) {
			throw new IllegalArgumentException("Input string cannot be null or empty.");
		}
		if (s.length() > 255) {
			throw new IllegalArgumentException("Input string cannot exceed 255 characters.");
		}
		MessageDigest md = MessageDigest.getInstance("SHA-256");
		md.update(s.getBytes(StandardCharsets.UTF_8));
		return md.digest();
	}

	/**
	 * Converts a byte array to a hexadecimal string.
	 */
	public static String bytesToHex(byte[] bytes) {
		if (bytes == null) return "";
		StringBuilder sb = new StringBuilder();
		for (byte b : bytes) {
			sb.append(String.format("%02x", b));
		}
		return sb.toString();
	}

	/**
     * Converts a hexadecimal string representation into a byte array.
     * @param s The input hexadecimal string. Must have even length.
     * @return The corresponding byte array.
     * @throws IllegalArgumentException if the string is null, has odd length, or contains invalid hex characters.
     */
    public static byte[] hexStringToByteArray(String s) {
        if (s == null || s.length() % 2 != 0) {
             throw new IllegalArgumentException("Hex string must be non-null and have an even length.");
        }
        int len = s.length();
        byte[] data = new byte[len / 2];
        for (int i = 0; i < len; i += 2) {
            int high = Character.digit(s.charAt(i), 16);
            int low = Character.digit(s.charAt(i + 1), 16);
            if (high == -1 || low == -1) {
                 throw new IllegalArgumentException("Invalid hex character found in string: " + s);
            }
            data[i / 2] = (byte) ((high << 4) + low);
        }
        return data;
    }

    /**
     * Calculates the distance between two hashIDs (byte arrays).
     * Distance is 256 - number of matching leading bits.
     * @param hash1 The first hashID.
     * @param hash2 The second hashID.
     * @return The distance (0-256).
     * @throws IllegalArgumentException if hash lengths are not equal or not 32 bytes (256 bits).
     */
    public static int calculateDistance(byte[] hash1, byte[] hash2) {
        if (hash1 == null || hash2 == null || hash1.length != hash2.length) {
            throw new IllegalArgumentException("Hash arrays must be non-null and have equal lengths.");
        }
        if (hash1.length != 32) {
             throw new IllegalArgumentException("Hash arrays must be 32 bytes long for SHA-256 distance calculation.");
        }

        int matchingBits = 0;
        for (int i = 0; i < hash1.length; i++) {
            if (hash1[i] == hash2[i]) {
                matchingBits += 8;
            } else {
                int xor = (hash1[i] & 0xFF) ^ (hash2[i] & 0xFF);
                int leadingZeros = Integer.numberOfLeadingZeros(xor) - 24;
                matchingBits += leadingZeros;
                break;
            }
        }
        return 256 - matchingBits;
    }

     /**
      * Encodes a string according to the CRN RFC format: "<space_count> <string> ".
      * @param input The string to encode.
      * @return The encoded string. Returns "0  " for null or empty input.
      */
    public static String encodeString(String input) {
        if (input == null || input.isEmpty()) {
            return "0  ";
        }
        int spaceCount = 0;
        for (int i = 0; i < input.length(); i++) {
            if (input.charAt(i) == ' ') {
                spaceCount++;
            }
        }
        return spaceCount + " " + input + " ";
    }

    /**
     * Decodes a string previously encoded with the CRN RFC format.
     * Assumes the input starts immediately after the response code (e.g., after "S Y ").
     * @param encodedPart The portion of the message containing the encoded string ("<space_count> <string> ").
     * @return The decoded string, or null if decoding fails.
     */
    public static String decodeString(String encodedPart) {
        if (encodedPart == null) return null;
        encodedPart = encodedPart.trim();
        if (encodedPart.isEmpty()) return "";

        int firstSpaceIndex = encodedPart.indexOf(' ');
        if (firstSpaceIndex <= 0) {
            return null;
        }

        try {
            String value = encodedPart.substring(firstSpaceIndex + 1);
            return value;
        } catch (IndexOutOfBoundsException e) {
            return null;
        } catch (Exception e) {
            return null;
        }
    }
}