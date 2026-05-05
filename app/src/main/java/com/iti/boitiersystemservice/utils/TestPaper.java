package com.iti.boitiersystemservice.utils;

import androidx.annotation.NonNull;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.util.NoSuchElementException;


public class TestPaper {
    private final String mManufacturer;
    private final String mCode;

    public static TestPaper create(String var0, String var1) {
        return new TestPaper(var0, var1);
    }

    private TestPaper(String var1, String var2) {
        this.mManufacturer = var1;
        this.mCode = var2;
    }

    public String getManufacturer() {
        return this.mManufacturer;
    }

    public String getCode() {
        return this.mCode;
    }

    @NonNull
    public String toString() {
        return "TestPaper{manufacturer='" + this.mManufacturer + '\'' + ", code='" + this.mCode + '\'' + '}';
    }


    public static class Code {

        public static final String CHECK3 = "CHECK3";

        public static final String C00 = "C00";

        public static final String C01 = "C01";

        public static final String C02 = "C02";

        public static final String C03 = "C03";

        public static final String C04 = "C04";

        public static final String C05 = "C05";

        public static final String C06 = "C06";

        public static final String C07 = "C07";

        public static final String C08 = "C08";

        public static final String C09 = "C09";

        public static final String C10 = "C10";

        public static final String C11 = "C11";

        public static final String C12 = "C12";

        public static final String C13 = "C13";

        public static final String C14 = "C14";

        public static final String C15 = "C15";

        public static final String C16 = "C16";

        public static final String C17 = "C17";

        public static final String C18 = "C18";

        public static final String C19 = "C19";

        public static final String C20 = "C20";

        public static final String C21 = "C21";

        public static final String C22 = "C22";

        public static final String C23 = "C23";

        public static final String C24 = "C24";

        public static final String C25 = "C25";

        public static final String C26 = "C26";

        public static final String C27 = "C27";

        public static final String C28 = "C28";

        public static final String C29 = "C29";

        public static final String C30 = "C30";

        public static final String C31 = "C31";

        public static final String C32 = "C32";

        public static final String C33 = "C33";

        public static final String C34 = "C34";

        public static final String C35 = "C35";

        public static final String _9CC3 = "9CC3";

        public static final String C3E2 = "C3E2";

        public static final String C5F2 = "C5F2";

        public static final String b0f3 = "b0f3";

        public static final String b141 = "b141";
        private static final String[] testPaperCode_HMD_bg = new String[]{"CHECK3"};
        private static final String[] testPaperCode_bene_bg = new String[]{"9CC3", "b0f3"};
        private static final String[] testPaperCode_bene_chol = new String[]{"C3E2", "C5F2"};
        private static final String[] testPaperCode_bene_ua = new String[]{"b141"};
        private static final String[] testPaperCode_yc_bg = new String[]{"C00", "C01", "C02", "C03", "C04", "C05", "C06", "C07", "C08", "C09", "C10", "C11", "C12", "C13", "C14", "C15", "C16", "C17", "C18", "C19", "C20", "C21", "C22", "C23", "C24", "C25", "C26", "C27", "C28", "C29", "C30", "C31", "C32", "C33", "C34", "C35"};

        public Code() {
        }

        public static String[] values(@NonNull String var0, int var1) {
            var0.hashCode();
            switch (var0) {
                case "Bene_Check":
                    if (var1 == 3) {
                        return testPaperCode_bene_bg;
                    }

                    if (var1 == 8) {
                        return testPaperCode_bene_ua;
                    }

                    if (var1 == 9) {
                        return testPaperCode_bene_chol;
                    }
                    break;
                case "HMD":
                    if (var1 == 3) {
                        return testPaperCode_HMD_bg;
                    }
                    break;
                case "Yi_Cheng":
                    if (var1 == 3) {
                        return testPaperCode_yc_bg;
                    }
            }

            throw new NoSuchElementException("No such test paper collection for manufacturer = " + var0 + ", measureType = " + var1);
        }

        public static int indexOf(@NonNull String[] var0, @NonNull String var1) {
            for (int var2 = 0; var2 < var0.length; ++var2) {
                if (var0[var2].equals(var1)) {
                    return var2;
                }
            }

            return -1;
        }

        @Retention(RetentionPolicy.SOURCE)
        public @interface Value {
        }
    }


    public static class Manufacturer {
        public static final String BENE_CHECK = "Bene_Check";
        public static final String HMD = "HMD";
        public static final String YI_CHENG = "Yi_Cheng";
        private static final String[] values = new String[]{"Bene_Check", "HMD", "Yi_Cheng"};

        public Manufacturer() {
        }

        public static String[] values() {
            return values;
        }

        public static int indexOf(String var0) {
            String[] var2;
            for (int var1 = 0; var1 < (var2 = values).length; ++var1) {
                if (var2[var1].equals(var0)) {
                    return var1;
                }
            }

            return -1;
        }

        @Retention(RetentionPolicy.SOURCE)
        public @interface Name {
        }
    }

}